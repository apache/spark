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

import java.io.{ByteArrayInputStream, ByteArrayOutputStream}
import java.lang.ref.Cleaner
import java.util.IdentityHashMap
import java.util.concurrent.atomic.AtomicBoolean

import scala.collection.mutable
import scala.util.control.NonFatal

import org.apache.spark.{SparkEnv, SparkException, TaskContext}
import org.apache.spark.internal.Logging
import org.apache.spark.rdd.RDD
import org.apache.spark.serializer.JavaSerializerInstance
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeSet, BindReferences, BoundReference, ColumnarUDF, SortOrder}
import org.apache.spark.sql.catalyst.plans.logical.{EvalColumnarUDFs, LogicalPlan}
import org.apache.spark.sql.catalyst.plans.physical.Partitioning
import org.apache.spark.sql.catalyst.util.CharVarcharUtils
import org.apache.spark.sql.columnar.ColumnarScalarFunction
import org.apache.spark.sql.errors.QueryExecutionErrors
import org.apache.spark.sql.execution.{SparkPlan, SparkStrategy, UnaryExecNode}
import org.apache.spark.sql.execution.metric.{SQLMetric, SQLMetrics}
import org.apache.spark.sql.execution.vectorized.WritableColumnVector
import org.apache.spark.sql.types.{DataType, DayTimeIntervalType, StringType, StructType, TimeType, UserDefinedType, YearMonthIntervalType}
import org.apache.spark.sql.vectorized.{ArrowColumnVector, ColumnarBatch, ColumnVector}
import org.apache.spark.util.{TaskInputThreads, Utils}

/** Plans the evaluation of columnar user-defined functions. */
object ColumnarUDFEvals extends SparkStrategy {
  override def apply(plan: LogicalPlan): Seq[SparkPlan] = plan match {
    case EvalColumnarUDFs(udfs, resultAttrs, requiredChildOutput, child) =>
      EvalColumnarUDFsExec(udfs, resultAttrs, requiredChildOutput, planLater(child)) :: Nil
    case _ => Nil
  }
}

/**
 * Evaluates calls of columnar user-defined functions, one batch at a time. The input and the
 * output are columnar: an output batch is the columns of the input batch that the node passes
 * on (`requiredChildOutput`), as they are, followed by one column per call. The arguments of
 * the calls are columns of the child. The node finds the columns of its child by their
 * attributes, so the child can have more columns than the node reads, in any order.
 *
 * This node runs the implementation of each function that Spark can run, its
 * [[ColumnarScalarFunction]]. An engine that replaces Spark's operators can replace this node
 * with one that runs another implementation, from `ColumnarUDF.engineImplementations`. A
 * function that Spark cannot run fails only when this node is executed, so that such an engine
 * has replaced the node by then.
 */
case class EvalColumnarUDFsExec(
    udfs: Seq[ColumnarUDF],
    resultAttrs: Seq[Attribute],
    requiredChildOutput: Seq[Attribute],
    child: SparkPlan) extends UnaryExecNode {

  override def output: Seq[Attribute] = requiredChildOutput ++ resultAttrs

  override def producedAttributes: AttributeSet = AttributeSet(resultAttrs)

  override def outputPartitioning: Partitioning = child.outputPartitioning

  override def outputOrdering: Seq[SortOrder] = child.outputOrdering

  override def supportsColumnar: Boolean = true

  // The ordinals, in the input batch, of the columns that are passed on.
  private def requiredChildOrdinals: Seq[Int] = requiredChildOutput.map { attr =>
    val ordinal = child.output.indexWhere(_.exprId == attr.exprId)
    if (ordinal < 0) {
      throw SparkException.internalError(s"$attr is not a column of the child of $nodeName.")
    }
    ordinal
  }

  // The columns of the child are passed on as they are, so they keep the classes that the
  // child declares, which the generated code of the operators above reads them with.
  override def vectorTypes: Option[Seq[String]] = child.vectorTypes.map { types =>
    requiredChildOrdinals.map(types) ++
      Seq.fill(resultAttrs.length)(classOf[ColumnVector].getName)
  }

  override lazy val metrics: Map[String, SQLMetric] = Map(
    "numOutputRows" -> SQLMetrics.createMetric(sparkContext, "number of output rows"),
    "numOutputBatches" -> SQLMetrics.createMetric(sparkContext, "number of output batches"),
    "evalTime" -> SQLMetrics.createNanoTimingMetric(sparkContext, "time in functions"))

  override protected def doExecute(): RDD[InternalRow] = {
    throw SparkException.internalError(s"$nodeName only supports columnar execution.")
  }

  override protected def doExecuteColumnar(): RDD[ColumnarBatch] = {
    val driverFunctions: Array[ColumnarScalarFunction] = udfs.map { udf =>
      udf.function.getOrElse {
        throw QueryExecutionErrors.columnarUDFNotExecutableError(
          udf.name, udf.engineImplementations.map(_.kind))
      }
    }.toArray
    // The instances that the calls of this node use: the calls of one instance share it. The
    // index of the instance of each call, and the first call of each instance, which names the
    // instance in an error.
    val instanceIndexes = new IdentityHashMap[ColumnarScalarFunction, Integer]
    val firstCallOfInstance = mutable.ArrayBuffer[Int]()
    val instanceOfCall: Array[Int] = driverFunctions.zipWithIndex.map { case (function, i) =>
      instanceIndexes.computeIfAbsent(function, _ => {
        firstCallOfInstance += i
        firstCallOfInstance.length - 1
      }).intValue()
    }
    val firstCalls: Array[Int] = firstCallOfInstance.toArray
    // The closures of the nodes of a stage are serialized together, so the nodes would share one
    // instance of a function that several of them call, and an operator between them can read
    // its child from another thread. The instances are serialized apart here, so that each
    // partition of this node reads its own instances, which only this node calls. They are
    // written and read by the closure serializer, as the function of a Scala UDF is, and in one
    // stream, so that an object that several of them refer to is written and read once.
    val serializedInstances: Array[Byte] = {
      val bytes = new ByteArrayOutputStream()
      val out = SparkEnv.get.closureSerializer.newInstance().serializeStream(bytes)
      try {
        firstCalls.foreach { i =>
          try {
            out.writeObject[ColumnarScalarFunction](driverFunctions(i))
          } catch {
            case NonFatal(e) =>
              throw QueryExecutionErrors.columnarUDFNotSerializableError(udfs(i).name, e)
          }
        }
      } finally {
        out.close()
      }
      bytes.toByteArray
    }
    val numInstances = firstCalls.length
    // The node of a call that is an argument of a call of this node.
    val childIsEval = child.isInstanceOf[EvalColumnarUDFsExec]
    val passedOnOrdinals: Array[Int] = requiredChildOrdinals.toArray
    // The ordinals, in the input batch, of the arguments of each call.
    val argOrdinals: Array[Array[Int]] = udfs.map { udf =>
      udf.children.map { arg =>
        BindReferences.bindReference(arg, child.output) match {
          case b: BoundReference => b.ordinal
          case other => throw SparkException.internalError(
            s"The argument $other of ${udf.name} is not a column of the child.")
        }
      }.toArray
    }.toArray
    val names: Array[String] = udfs.map(_.name).toArray
    val inputTypeStrings: Array[String] =
      udfs.map(_.children.map(_.dataType.catalogString).mkString(", ")).toArray
    val resultTypes: Array[DataType] = udfs.map(_.dataType).toArray
    // The types that the results are compared with. A column vector has the SQL type of a
    // user-defined type, so a declared type gets the same replacement. CHAR and VARCHAR, which
    // a declared type has when they are first-class types, are compared as STRING on both
    // sides, so that the vector of such a result can be of either type.
    val resultVectorTypes: Array[DataType] = resultTypes.map(EvalColumnarUDFsExec.vectorType)
    // The same types without the details that an Arrow vector does not tell.
    val resultArrowTypes: Array[DataType] =
      resultVectorTypes.map(EvalColumnarUDFsExec.withoutArrowDetails)
    val numOutputRows = longMetric("numOutputRows")
    val numOutputBatches = longMetric("numOutputBatches")
    val evalTime = longMetric("evalTime")
    val numPassedOn = passedOnOrdinals.length
    val numFunctions = udfs.length

    child.executeColumnar().mapPartitionsInternal { batches =>
      // The class loader of the thread that builds the iterator, which is the one of the task.
      // The first batch can be asked for by another thread, such as one of a pool, which has
      // the class loader of the task that created it.
      val loader = Utils.getContextOrSparkClassLoader
      // The state of the iterator is guarded by its lock. A task completion listener runs on
      // the thread of the task, while the iterator can be read by a thread that the task does
      // not wait for, as under a script transformation or `RDD.pipe`. The lock keeps the
      // listener from closing an instance that is evaluating a batch, and a batch from being
      // evaluated by an instance that is closed.
      new Iterator[ColumnarBatch] {
        // The results of the current batch and the instances of this partition, which this
        // node releases. The instances are read when the first batch is evaluated, and dropped
        // once they are closed: a task can read several partitions, as below a coalesce, and
        // holds this iterator until it ends.
        private val resources = new EvalColumnarUDFsExec.Resources

        // Releases them once this iterator is unreachable, if a thread that the task did not
        // wait for was left with them and did not ask for another batch.
        private val cleanable = EvalColumnarUDFsExec.cleaner.register(this, resources)

        // The instance of each call.
        private var functions: Array[ColumnarScalarFunction] = null

        // Whether the task has completed. No batch is evaluated afterwards.
        private var taskCompleted = false

        // Whether the results and the instances are released, at the end of the input or
        // once the task has completed.
        private var released = false

        // Whether `next` returned a batch and was not called again since, so that a consumer
        // may still read the batch.
        private var batchReturned = false

        // Whether the node below was asked to release what it was left with.
        private var childAsked = false

        // The context of the task that builds this iterator.
        private val context: Option[TaskContext] = Option(TaskContext.get())

        // Set once a thread that the task does not wait for reads the input of the task (see
        // `TaskInputThreads`).
        private val unawaitedInputThread: Option[AtomicBoolean] =
          context.map(TaskInputThreads.unawaitedFlag)

        // Closes the results, and then the instances that returned them.
        private def release(): Unit = {
          released = true
          functions = null
          batchReturned = false
          try {
            resources.release()
          } finally {
            cleanable.clean()
          }
        }

        context.foreach(_.addTaskCompletionListener[Unit] { _ =>
          synchronized {
            taskCompleted = true
            // A thread that the task does not wait for may still read the batch that this
            // node returned last. Its results, and the instances whose memory they may use,
            // are then left to that thread, which releases them when it asks for the next
            // batch. If it never does, as a thread that ends with the task, they are released
            // once this iterator is unreachable. The thread that got the batch does not tell
            // who reads it: a script transformation asks for the first batch on the thread of
            // the task, and reads it on another one.
            val mayBeRead = batchReturned && unawaitedInputThread.exists(_.get())
            if (!mayBeRead) release()
          }
        })

        // Reads the instances of this partition. A failure, such as the one of a native library
        // that a class loads when it is initialized, names the function.
        private def readFunctions(): Unit = {
          val instances = new Array[ColumnarScalarFunction](numInstances)
          // Set before they are read, so that those that are read before a failure are closed.
          resources.setInstances(instances)
          val bytes = new ByteArrayInputStream(serializedInstances)
          val in = SparkEnv.get.closureSerializer.newInstance() match {
            case java: JavaSerializerInstance => java.deserializeStream(bytes, loader)
            case other => other.deserializeStream(bytes)
          }
          try {
            var k = 0
            while (k < numInstances) {
              instances(k) = try {
                in.readObject[ColumnarScalarFunction]()
              } catch {
                case e @ (NonFatal(_) | _: LinkageError) =>
                  val i = firstCalls(k)
                  throw QueryExecutionErrors.failedExecuteUserDefinedFunctionError(
                    names(i), inputTypeStrings(i), resultTypes(i).catalogString, e)
              }
              k += 1
            }
          } finally {
            in.close()
          }
          functions = instanceOfCall.map(instances(_))
        }

        // Whether the two results are one vector, or two Arrow vectors over one value vector.
        private def isSameVector(a: ColumnVector, b: ColumnVector): Boolean = {
          (a eq b) || ((a, b) match {
            case (x: ArrowColumnVector, y: ArrowColumnVector) =>
              x.getValueVector eq y.getValueVector
            case _ => false
          })
        }

        // Whether the function has returned the vector before: for an earlier call over this
        // batch, whose values the vector would replace, or for the previous batch, whose
        // results are closed. This cannot keep a function from writing into a vector that is
        // closed, which it does before it returns.
        private def isReusedResult(
            result: ColumnVector, batchResults: Array[ColumnVector], count: Int): Boolean = {
          var j = 0
          while (j < count) {
            if (isSameVector(result, batchResults(j))) return true
            j += 1
          }
          resources.previous.exists(r => r != null && isSameVector(result, r))
        }

        // Whether `vector` is `column` or a vector inside it. A writable vector, which the
        // vectorized readers and `RowToColumnarExec` produce, gives its children for every
        // type that has them: the fields of a struct, the elements of an array, the keys and
        // values of a map. Other vectors are only known to give the fields of a struct.
        private def isPartOf(column: ColumnVector, vector: ColumnVector): Boolean = {
          (column eq vector) || (column match {
            case w: WritableColumnVector =>
              (0 until w.getNumChildren).exists(i => isPartOf(w.getChild(i), vector))
            case _ => column.dataType() match {
              case s: StructType =>
                s.fields.indices.exists(i => isPartOf(column.getChild(i), vector))
              case _ => false
            }
          })
        }

        private def isInputColumn(batch: ColumnarBatch, vector: ColumnVector): Boolean = {
          var i = 0
          while (i < batch.numCols()) {
            if (isPartOf(batch.column(i), vector)) return true
            i += 1
          }
          false
        }

        // Whether a batch can still be evaluated. Once the task has completed, the thread that
        // asks is done with the last batch, which is released if the listener left it.
        //
        // The context is asked as well, since it is completed before any completion listener
        // runs, and the listeners of the nodes of a task run one after another: a node above
        // can ask this node, with `releaseChild`, before the listener of this node has run.
        // This node then releases here, and its listener finds no batch that is still read.
        private def canEvaluate: Boolean = {
          if (!taskCompleted && context.exists(_.isCompleted())) taskCompleted = true
          if (taskCompleted && !released) release()
          !taskCompleted && !released
        }

        // Once the task has completed, this node no longer reads its child. The node of a call
        // that is an argument of a call of this node was left with its last results as this
        // node was, by the same thread, so it is asked once more, which makes it release them.
        private def releaseChild(): Unit = {
          if (childIsEval && !childAsked) {
            childAsked = true
            batches.hasNext
          }
        }

        // The child is read outside of the lock, so that the completion listener only waits
        // for a function, not for the child.
        override def hasNext: Boolean = {
          if (!synchronized(canEvaluate)) {
            releaseChild()
            false
          } else {
            val more = batches.hasNext
            if (!more) synchronized(release())
            more
          }
        }

        private def taskHasCompleted(): Nothing = {
          releaseChild()
          throw new NoSuchElementException("The task has completed.")
        }

        override def next(): ColumnarBatch = {
          val canRead = synchronized {
            if (canEvaluate) {
              batchReturned = false
              resources.closeResults()
              true
            } else {
              false
            }
          }
          if (!canRead) taskHasCompleted()
          val batch = batches.next()
          val result = synchronized {
            if (canEvaluate) {
              val evaluated = try {
                evaluate(batch)
              } catch {
                // No thread reads the results of a batch that failed, so they are not left
                // to one.
                case t: Throwable =>
                  try {
                    release()
                  } catch {
                    case NonFatal(e) => t.addSuppressed(e)
                  }
                  throw t
              }
              batchReturned = true
              evaluated
            } else {
              null
            }
          }
          if (result == null) taskHasCompleted()
          result
        }

        private def evaluate(batch: ColumnarBatch): ColumnarBatch = {
          if (functions == null) readFunctions()
          val numRows = batch.numRows()
          val columns = new Array[ColumnVector](numPassedOn + numFunctions)
          var i = 0
          while (i < numPassedOn) {
            columns(i) = batch.column(passedOnOrdinals(i))
            i += 1
          }
          val start = System.nanoTime()
          val newResults = new Array[ColumnVector](numFunctions)
          resources.setResults(newResults)
          i = 0
          while (i < numFunctions) {
            val args = new ColumnarBatch(argOrdinals(i).map(batch.column), numRows)
            val result = try {
              functions(i).eval(args)
            } catch {
              // A function that calls a native library can fail with a `LinkageError`, which
              // is not a `NonFatal` one.
              case e @ (NonFatal(_) | _: LinkageError) =>
                throw QueryExecutionErrors.failedExecuteUserDefinedFunctionError(
                  names(i), inputTypeStrings(i), resultTypes(i).catalogString, e)
            }
            // This node closes the results, and the child still owns its columns: it can use
            // them again for its next batch. So a result that is a column of the child, or a
            // vector inside one, is not kept as a result, and is rejected.
            if (result != null && isInputColumn(batch, result)) {
              throw QueryExecutionErrors.columnarUDFResultIsArgumentError(names(i))
            }
            // A vector that the function returned before is not kept either: it is closed
            // with the earlier result, or is closed already.
            if (result != null && isReusedResult(result, newResults, i)) {
              throw QueryExecutionErrors.columnarUDFResultReusedError(names(i))
            }
            // Set before the checks, so that a vector that fails them is closed as well.
            newResults(i) = result
            if (result == null ||
                !EvalColumnarUDFsExec.hasType(result, resultVectorTypes(i), resultArrowTypes(i))) {
              throw QueryExecutionErrors.columnarUDFResultTypeMismatchError(
                names(i), Option(result).map(_.dataType()), resultTypes(i))
            }
            // A vector that is too short would be read past its end by the operators above.
            // A writable vector tells how many values it can hold, and an Arrow vector how
            // many values it has, which its count of nulls also depends on. Other vectors do
            // not tell either.
            result match {
              case w: WritableColumnVector if w.getCapacity < numRows =>
                throw QueryExecutionErrors.columnarUDFResultTooShortError(
                  names(i), w.getCapacity, numRows)
              case a: ArrowColumnVector if a.getValueVector.getValueCount < numRows =>
                throw QueryExecutionErrors.columnarUDFResultTooShortError(
                  names(i), a.getValueVector.getValueCount, numRows)
              case _ =>
            }
            columns(numPassedOn + i) = newResults(i)
            i += 1
          }
          evalTime += System.nanoTime() - start
          numOutputRows += numRows
          numOutputBatches += 1
          new ColumnarBatch(columns, numRows)
        }
      }
    }
  }

  override protected def withNewChildInternal(newChild: SparkPlan): EvalColumnarUDFsExec =
    copy(child = newChild)
}

object EvalColumnarUDFsExec extends Logging {

  // Releases what a thread that its task did not wait for was left with, and did not release.
  private lazy val cleaner = Cleaner.create()

  /**
   * What the iterator of a partition releases: the results of its current batch, and the
   * instances of the functions. It refers neither to the iterator, so that a Cleaner can
   * release them once the iterator is unreachable, nor to the node.
   */
  private final class Resources extends Runnable {
    private var instances: Array[ColumnarScalarFunction] = null

    // The results of the current batch, which the node owns.
    private var results: Array[ColumnVector] = Array.empty

    // The results of the previous batch, which are closed. They are kept to reject a function
    // that returns one of them again.
    private var previousResults: Array[ColumnVector] = Array.empty

    def setInstances(newInstances: Array[ColumnarScalarFunction]): Unit = synchronized {
      instances = newInstances
    }

    def setResults(newResults: Array[ColumnVector]): Unit = synchronized {
      results = newResults
    }

    def previous: Array[ColumnVector] = synchronized(previousResults)

    // Closes every result, also when the close of one of them fails, and fails with the first
    // failure then.
    def closeResults(): Unit = synchronized {
      val toClose = results
      if (toClose.nonEmpty) previousResults = toClose
      results = Array.empty
      var failure: Throwable = null
      toClose.foreach { result =>
        if (result != null) {
          try {
            result.close()
          } catch {
            case e @ (NonFatal(_) | _: InterruptedException) =>
              if (failure == null) failure = e else failure.addSuppressed(e)
          }
        }
      }
      if (failure != null) throw failure
    }

    // Releases what the instances hold. A failure is logged, and does not fail a task that has
    // computed its result. The thread can be one that its task has interrupted, and still
    // closes every instance.
    def closeFunctions(): Unit = synchronized {
      val toClose = instances
      instances = null
      previousResults = Array.empty
      if (toClose != null) {
        var interrupted = false
        toClose.foreach {
          case c: AutoCloseable =>
            try {
              c.close()
            } catch {
              case e: InterruptedException =>
                interrupted = true
                logWarning("Failed to close an instance of a columnar function.", e)
              case e @ (NonFatal(_) | _: LinkageError) =>
                logWarning("Failed to close an instance of a columnar function.", e)
            }
          case _ =>
        }
        if (interrupted) Thread.currentThread().interrupt()
      }
    }

    // Closes the results, and then the instances that returned them.
    def release(): Unit = synchronized {
      try {
        closeResults()
      } finally {
        closeFunctions()
      }
    }

    // Run by the Cleaner, and when the iterator has released them itself, which leaves nothing
    // to close.
    override def run(): Unit = {
      try {
        release()
      } catch {
        case e @ (NonFatal(_) | _: InterruptedException) =>
          logWarning("Failed to close a result of a columnar function.", e)
      }
    }
  }

  // The details of a type that an Arrow vector does not always tell, and that do not change
  // how its values are stored. An Arrow vector has the default bounds of an interval type and
  // the default collation of a string, and tells the precision of a TIME only with Spark's own
  // field metadata. The function makes sure that the values fit the declared type, as it does
  // for the length of CHAR and VARCHAR.
  private def withoutArrowDetails(dataType: DataType): DataType = {
    dataType.transformRecursively {
      case _: StringType => StringType
      case _: DayTimeIntervalType => DayTimeIntervalType.DEFAULT
      case _: YearMonthIntervalType => YearMonthIntervalType.DEFAULT
      case _: TimeType => TimeType(TimeType.DEFAULT_PRECISION)
    }
  }

  /**
   * The type that the vector of a result of the given type is compared by. A column vector has
   * the SQL type of a user-defined type, and CHAR and VARCHAR are compared as STRING.
   */
  private def vectorType(dataType: DataType): DataType = {
    CharVarcharUtils.replaceCharVarcharWithStringAlways(dataType.transformRecursively {
      case udt: UserDefinedType[_] => udt.sqlType
    })
  }

  /**
   * Whether the result has the type `expected`, which is the `vectorType` of a declared type,
   * or, for an Arrow vector, `expectedOfArrow`, which leaves out the details that such a vector
   * does not tell. The type of another vector is exact.
   */
  private def hasType(
      result: ColumnVector, expected: DataType, expectedOfArrow: DataType): Boolean = {
    val actual = CharVarcharUtils.replaceCharVarcharWithStringAlways(result.dataType())
    result match {
      case _: ArrowColumnVector =>
        DataType.equalsStructurally(withoutArrowDetails(actual), expectedOfArrow, true)
      case _ =>
        DataType.equalsStructurally(actual, expected, true)
    }
  }
}
