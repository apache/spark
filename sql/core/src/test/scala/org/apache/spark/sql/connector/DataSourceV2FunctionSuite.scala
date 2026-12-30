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

package org.apache.spark.sql.connector

import java.util.Collections

import scala.collection.immutable.BitSet

import test.org.apache.spark.sql.connector.catalog.functions._
import test.org.apache.spark.sql.connector.catalog.functions.JavaLongAdd._
import test.org.apache.spark.sql.connector.catalog.functions.JavaRandomAdd._
import test.org.apache.spark.sql.connector.catalog.functions.JavaStrLen._

import org.apache.spark.SparkUnsupportedOperationException
import org.apache.spark.sql.{AnalysisException, DataFrame, Row}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{BoundReference, TransformExpression}
import org.apache.spark.sql.catalyst.expressions.CodegenObjectFactoryMode.{FALLBACK, NO_CODEGEN}
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, V2Aggregator}
import org.apache.spark.sql.connector.catalog.{BasicInMemoryTableCatalog, Identifier, InMemoryCatalog, SupportsNamespaces}
import org.apache.spark.sql.connector.catalog.functions.{AggregateFunction, _}
import org.apache.spark.sql.execution.ProjectExec
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._
import org.apache.spark.tags.DataSourceV2Test
import org.apache.spark.unsafe.types.UTF8String

object IntAverage extends AggregateFunction[(Int, Int), Int] {
  override def name(): String = "iavg"
  override def canonicalName(): String = "h2.iavg"
  override def inputTypes(): Array[DataType] = Array(IntegerType)
  override def resultType(): DataType = IntegerType

  override def newAggregationState(): (Int, Int) = (0, 0)

  override def update(state: (Int, Int), input: InternalRow): (Int, Int) = {
    if (input.isNullAt(0)) {
      state
    } else {
      val i = input.getInt(0)
      state match {
        case (_, 0) =>
          (i, 1)
        case (total, count) =>
          (total + i, count + 1)
      }
    }
  }

  override def merge(leftState: (Int, Int), rightState: (Int, Int)): (Int, Int) = {
    (leftState._1 + rightState._1, leftState._2 + rightState._2)
  }

  override def produceResult(state: (Int, Int)): Int = state._1 / state._2
}

object LongAverage extends AggregateFunction[(Long, Long), Long] {
  override def name(): String = "iavg"
  override def canonicalName(): String = "h2.iavg"
  override def inputTypes(): Array[DataType] = Array(LongType)
  override def resultType(): DataType = LongType

  override def newAggregationState(): (Long, Long) = (0L, 0L)

  override def update(state: (Long, Long), input: InternalRow): (Long, Long) = {
    if (input.isNullAt(0)) {
      state
    } else {
      val l = input.getLong(0)
      state match {
        case (_, 0L) =>
          (l, 1)
        case (total, count) =>
          (total + l, count + 1L)
      }
    }
  }

  override def merge(leftState: (Long, Long), rightState: (Long, Long)): (Long, Long) = {
    (leftState._1 + rightState._1, leftState._2 + rightState._2)
  }

  override def produceResult(state: (Long, Long)): Long = state._1 / state._2
}

object IntegralAverage extends UnboundFunction {
  override def name(): String = "iavg"

  override def bind(inputType: StructType): BoundFunction = {
    if (inputType.fields.length > 1) {
      throw new UnsupportedOperationException("Too many arguments")
    }

    inputType.fields(0).dataType match {
      case _: IntegerType => IntAverage
      case _: LongType => LongAverage
      case dataType =>
        throw new UnsupportedOperationException(s"Unsupported non-integral type: $dataType")
    }
  }

  override def description(): String =
    """iavg: produces an average using integer division, ignoring nulls
      |  iavg(int) -> int
      |  iavg(bigint) -> bigint""".stripMargin
}

// `IntegralAverage`, but its bound function says it is not deterministic, as a sampling aggregate
// may.
object NondeterministicIntegralAverage extends UnboundFunction {
  override def name(): String = "nondeterministic_iavg"

  override def bind(inputType: StructType): BoundFunction = NondeterministicAggregate(
    IntegralAverage.bind(inputType).asInstanceOf[AggregateFunction[java.io.Serializable, Any]])

  override def description(): String = s"$name: iavg, but not deterministic"
}

// A case class, so that both analyzers of a dual run bind equal functions.
case class NondeterministicAggregate(f: AggregateFunction[java.io.Serializable, Any])
  extends AggregateFunction[java.io.Serializable, Any] {
  override def name(): String = f.name()
  override def canonicalName(): String = f.canonicalName()
  override def inputTypes(): Array[DataType] = f.inputTypes()
  override def resultType(): DataType = f.resultType()
  override def isDeterministic(): Boolean = false

  override def newAggregationState(): java.io.Serializable = f.newAggregationState()

  override def update(state: java.io.Serializable, input: InternalRow): java.io.Serializable =
    f.update(state, input)

  override def merge(
      leftState: java.io.Serializable,
      rightState: java.io.Serializable): java.io.Serializable = f.merge(leftState, rightState)

  override def produceResult(state: java.io.Serializable): Any = f.produceResult(state)
}

object CountInputs extends UnboundFunction {
  override def name(): String = "count_inputs"

  override def bind(inputType: StructType): BoundFunction = BoundCountInputs

  override def description(): String =
    "count_inputs: counts its input rows, including those with a NULL input"
}

object BoundCountInputs extends AggregateFunction[java.lang.Long, Long] {
  override def name(): String = "count_inputs"
  override def inputTypes(): Array[DataType] = Array(IntegerType)
  override def resultType(): DataType = LongType

  override def newAggregationState(): java.lang.Long = 0L

  override def update(state: java.lang.Long, input: InternalRow): java.lang.Long = state + 1

  override def merge(leftState: java.lang.Long, rightState: java.lang.Long): java.lang.Long =
    leftState + rightState

  override def produceResult(state: java.lang.Long): Long = state
}

case class StrLen(impl: BoundFunction) extends UnboundFunction {
  override def name(): String = "strlen"

  override def bind(inputType: StructType): BoundFunction = {
    if (inputType.fields.length != 1) {
      throw new UnsupportedOperationException("Expect exactly one argument");
    }
    inputType.fields(0).dataType match {
      case StringType => impl
      case _ =>
        throw new UnsupportedOperationException("Expect StringType")
    }
  }

  override def description(): String =
    "strlen: returns the length of the input string  strlen(string) -> int"
}

// Binds any arguments and returns `result`, so that a test can shadow a built-in of any arity.
case class ConstantStringOfAnyArity(result: String) extends UnboundFunction {
  override def name(): String = "constant_string_of_any_arity"

  override def bind(inputType: StructType): BoundFunction =
    BoundConstantString(inputType.fields.map(_.dataType).toSeq, result)

  override def description(): String = s"$name: returns '$result' for any arguments"
}

// A case class, so that both analyzers of a dual run bind equal functions.
case class BoundConstantString(argTypes: Seq[DataType], result: String)
  extends ScalarFunction[UTF8String] {
  override def inputTypes(): Array[DataType] = argTypes.toArray
  override def resultType(): DataType = StringType
  override def name(): String = "constant_string"
  override def produceResult(input: InternalRow): UTF8String = UTF8String.fromString(result)
}

@DataSourceV2Test
class DataSourceV2FunctionSuite extends DatasourceV2SQLBase {
  private val emptyProps: java.util.Map[String, String] = Collections.emptyMap[String, String]

  private def addFunction(ident: Identifier, fn: UnboundFunction): Unit = {
    catalog("testcat").asInstanceOf[InMemoryCatalog].createFunction(ident, fn)
  }

  test("undefined function") {
    withSQLConf(SQLConf.DEFAULT_CATALOG.key -> "testcat") {
      checkError(
        exception = intercept[AnalysisException](
          sql("SELECT testcat.non_exist('abc')").collect()
        ),
        condition = "UNRESOLVED_ROUTINE",
        parameters = Map(
          "routineName" -> "`testcat`.`non_exist`",
          "searchPath" -> "[`system`.`builtin`, `system`.`session`, `testcat`]"),
        context = ExpectedContext(
          fragment = "testcat.non_exist('abc')",
          start = 7,
          stop = 30))
    }
  }

  test("non-function catalog") {
    withSQLConf("spark.sql.catalog.testcat" -> classOf[BasicInMemoryTableCatalog].getName) {
      checkError(
        exception = intercept[AnalysisException](
          sql("SELECT testcat.strlen('abc')").collect()
        ),
        condition = "MISSING_CATALOG_ABILITY.FUNCTIONS",
        parameters = Map("plugin" -> "testcat")
      )
    }
  }

  test("DESCRIBE FUNCTION: only support session catalog") {
    addFunction(Identifier.of(Array.empty, "abc"), new JavaStrLen(new JavaStrLenNoImpl))

    checkError(
      exception = intercept[AnalysisException] {
        sql("DESCRIBE FUNCTION testcat.abc")
      },
      condition = "MISSING_CATALOG_ABILITY.FUNCTIONS",
      parameters = Map("plugin" -> "testcat")
    )

    checkError(
      exception = intercept[AnalysisException] {
        sql("DESCRIBE FUNCTION default.ns1.ns2.fun")
      },
      condition = "REQUIRES_SINGLE_PART_NAMESPACE",
      parameters = Map(
        "sessionCatalog" -> "spark_catalog",
        "identifier" -> "`default`.`ns1`.`ns2`.`fun`")
    )
  }

  test("DROP FUNCTION: only support session catalog") {
    addFunction(Identifier.of(Array.empty, "abc"), new JavaStrLen(new JavaStrLenNoImpl))

    val e = intercept[AnalysisException] {
      sql("DROP FUNCTION testcat.abc")
    }
    assert(e.message.contains("Catalog testcat does not support DROP FUNCTION"))

    checkError(
      exception = intercept[AnalysisException] {
        sql("DROP FUNCTION default.ns1.ns2.fun")
      },
      condition = "REQUIRES_SINGLE_PART_NAMESPACE",
      parameters = Map(
        "sessionCatalog" -> "spark_catalog",
        "identifier" -> "`default`.`ns1`.`ns2`.`fun`")
    )
  }

  test("DROP FUNCTION IF EXISTS in non-existing namespace should not fail") {
    // This should not throw any exception - the namespace doesn't exist but IF EXISTS is specified
    sql("DROP FUNCTION IF EXISTS non_existing_db.non_existing_func")
  }

  test("CREATE FUNCTION: only support session catalog") {
    val e = intercept[AnalysisException] {
      sql("CREATE FUNCTION testcat.ns1.ns2.fun as 'f'")
    }
    assert(e.message.contains("Catalog testcat does not support CREATE FUNCTION"))

    val e1 = intercept[AnalysisException] {
      sql("CREATE FUNCTION default.ns1.ns2.fun as 'f'")
    }
    assert(e1.message.contains("requires a single-part namespace"))
  }

  test("REFRESH FUNCTION: only support session catalog") {
    addFunction(Identifier.of(Array.empty, "abc"), new JavaStrLen(new JavaStrLenNoImpl))

    val e = intercept[AnalysisException] {
      sql("REFRESH FUNCTION testcat.abc")
    }
    assert(e.message.contains("Catalog testcat does not support REFRESH FUNCTION"))

    checkError(
      exception = intercept[AnalysisException] {
        sql("REFRESH FUNCTION default.ns1.ns2.fun")
      },
      condition = "REQUIRES_SINGLE_PART_NAMESPACE",
      parameters = Map(
        "sessionCatalog" -> "spark_catalog",
        "identifier" -> "`default`.`ns1`.`ns2`.`fun`")
    )
  }

  test("built-in with non-function catalog should still work") {
    withSQLConf(SQLConf.DEFAULT_CATALOG.key -> "testcat",
      "spark.sql.catalog.testcat" -> classOf[BasicInMemoryTableCatalog].getName) {
      checkAnswer(sql("SELECT length('abc')"), Row(3))
    }
  }

  test("built-in with default v2 function catalog") {
    withSQLConf(SQLConf.DEFAULT_CATALOG.key -> "testcat") {
      checkAnswer(sql("SELECT length('abc')"), Row(3))
    }
  }

  test("looking up higher-order function with non-session catalog") {
    checkAnswer(sql("SELECT transform(array(1, 2, 3), x -> x + 1)"),
      Row(Array(2, 3, 4)) :: Nil)
  }

  test("built-in override with default v2 function catalog") {
    // a built-in function with the same name should take higher priority
    withSQLConf(SQLConf.DEFAULT_CATALOG.key -> "testcat") {
      addFunction(Identifier.of(Array.empty, "length"), new JavaStrLen(new JavaStrLenNoImpl))
      checkAnswer(sql("SELECT length('abc')"), Row(3))
    }
  }

  test("built-in override with non-session catalog") {
    addFunction(Identifier.of(Array.empty, "length"), new JavaStrLen(new JavaStrLenNoImpl))
    checkAnswer(sql("SELECT length('abc')"), Row(3))
  }

  test("temp function override with default v2 function catalog") {
    val className = "test.org.apache.spark.sql.JavaStringLength"
    sql(s"CREATE FUNCTION length AS '$className'")

    withSQLConf(SQLConf.DEFAULT_CATALOG.key -> "testcat") {
      addFunction(Identifier.of(Array.empty, "length"), new JavaStrLen(new JavaStrLenNoImpl))
      checkAnswer(sql("SELECT length('abc')"), Row(3))
    }
  }

  test("view should use captured catalog and namespace for function lookup") {
    val viewName = "my_view"
    withView(viewName) {
      withSQLConf(SQLConf.DEFAULT_CATALOG.key -> "testcat") {
        catalog("testcat").asInstanceOf[SupportsNamespaces].createNamespace(Array("ns"), emptyProps)
        addFunction(Identifier.of(Array("ns"), "my_avg"), IntegralAverage)
        sql("USE ns")
        sql(s"CREATE TEMPORARY VIEW $viewName AS SELECT my_avg(col1) FROM values (1), (2), (3)")
      }

      // change default catalog and namespace and add a function with the same name but with no
      // implementation
      withSQLConf(SQLConf.DEFAULT_CATALOG.key -> "testcat2") {
        catalog("testcat2").asInstanceOf[SupportsNamespaces]
          .createNamespace(Array("ns2"), emptyProps)
        addFunction(Identifier.of(Array("ns2"), "my_avg"), NoImplAverage)
        sql("USE ns2")
        checkAnswer(sql(s"SELECT * FROM $viewName"), Row(2.0) :: Nil)
      }
    }
  }

  test("scalar function: with default produceResult method") {
    catalog("testcat").asInstanceOf[SupportsNamespaces].createNamespace(Array("ns"), emptyProps)
    addFunction(Identifier.of(Array("ns"), "strlen"), StrLen(StrLenDefault))
    checkAnswer(sql("SELECT testcat.ns.strlen('abc')"), Row(3) :: Nil)
  }

  test("scalar function: with default produceResult method w/ expression") {
    catalog("testcat").asInstanceOf[SupportsNamespaces].createNamespace(Array("ns"), emptyProps)
    addFunction(Identifier.of(Array("ns"), "strlen"), StrLen(StrLenDefault))
    checkAnswer(sql("SELECT testcat.ns.strlen(substr('abcde', 3))"), Row(3) :: Nil)
  }

  test("scalar function: lookup magic method") {
    catalog("testcat").asInstanceOf[SupportsNamespaces].createNamespace(Array("ns"), emptyProps)
    addFunction(Identifier.of(Array("ns"), "strlen"), StrLen(StrLenMagic))
    checkAnswer(sql("SELECT testcat.ns.strlen('abc')"), Row(3) :: Nil)
  }

  test("scalar function: lookup magic method w/ expression") {
    catalog("testcat").asInstanceOf[SupportsNamespaces].createNamespace(Array("ns"), emptyProps)
    addFunction(Identifier.of(Array("ns"), "strlen"), StrLen(StrLenMagic))
    checkAnswer(sql("SELECT testcat.ns.strlen(substr('abcde', 3))"), Row(3) :: Nil)
  }

  test("scalar function: bad magic method") {
    catalog("testcat").asInstanceOf[SupportsNamespaces].createNamespace(Array("ns"), emptyProps)
    addFunction(Identifier.of(Array("ns"), "strlen"), StrLen(StrLenBadMagic))
    intercept[SparkUnsupportedOperationException](sql("SELECT testcat.ns.strlen('abc')").collect())
  }

  test("scalar function: bad magic method with default impl") {
    catalog("testcat").asInstanceOf[SupportsNamespaces].createNamespace(Array("ns"), emptyProps)
    addFunction(Identifier.of(Array("ns"), "strlen"), StrLen(StrLenBadMagicWithDefault))
    checkAnswer(sql("SELECT testcat.ns.strlen('abc')"), Row(3) :: Nil)
  }

  test("scalar function: no implementation found") {
    catalog("testcat").asInstanceOf[SupportsNamespaces].createNamespace(Array("ns"), emptyProps)
    addFunction(Identifier.of(Array("ns"), "strlen"), StrLen(StrLenNoImpl))
    intercept[SparkUnsupportedOperationException](sql("SELECT testcat.ns.strlen('abc')").collect())
  }

  test("scalar function: invalid parameter type or length") {
    catalog("testcat").asInstanceOf[SupportsNamespaces].createNamespace(Array("ns"), emptyProps)
    addFunction(Identifier.of(Array("ns"), "strlen"), StrLen(StrLenDefault))

    checkError(
      exception = intercept[AnalysisException](sql("SELECT testcat.ns.strlen(42)")),
      condition = "_LEGACY_ERROR_TEMP_1198",
      parameters = Map(
        "unbound" -> "strlen",
        "arguments" -> "int",
        "unsupported" -> "Expect StringType"
      ),
      context = ExpectedContext(
        fragment = "testcat.ns.strlen(42)",
        start = 7,
        stop = 27
      )
    )

    checkError(
      exception = intercept[AnalysisException](sql("SELECT testcat.ns.strlen('a', 'b')")),
      condition = "_LEGACY_ERROR_TEMP_1198",
      parameters = Map(
        "unbound" -> "strlen",
        "arguments" -> "string, string",
        "unsupported" -> "Expect exactly one argument"
      ),
      context = ExpectedContext(
        fragment = "testcat.ns.strlen('a', 'b')",
        start = 7,
        stop = 33
      )
    )
  }

  test("scalar function: default produceResult in Java") {
    catalog("testcat").asInstanceOf[SupportsNamespaces].createNamespace(Array("ns"), emptyProps)
    addFunction(Identifier.of(Array("ns"), "strlen"),
      new JavaStrLen(new JavaStrLenDefault))
    checkAnswer(sql("SELECT testcat.ns.strlen('abc')"), Row(3) :: Nil)
  }

  test("scalar function: magic method in Java") {
    catalog("testcat").asInstanceOf[SupportsNamespaces].createNamespace(Array("ns"), emptyProps)
    addFunction(Identifier.of(Array("ns"), "strlen"),
      new JavaStrLen(new JavaStrLenMagic))
    checkAnswer(sql("SELECT testcat.ns.strlen('abc')"), Row(3) :: Nil)
  }

  test("scalar function: static magic method in Java") {
    catalog("testcat").asInstanceOf[SupportsNamespaces].createNamespace(Array("ns"), emptyProps)
    addFunction(Identifier.of(Array("ns"), "strlen"),
      new JavaStrLen(new JavaStrLenStaticMagic))
    checkAnswer(sql("SELECT testcat.ns.strlen('abc')"), Row(3) :: Nil)
  }

  test("scalar function: magic method should take higher precedence in Java") {
    catalog("testcat").asInstanceOf[SupportsNamespaces].createNamespace(Array("ns"), emptyProps)
    addFunction(Identifier.of(Array("ns"), "strlen"),
      new JavaStrLen(new JavaStrLenBoth))
    // to differentiate, the static method returns string length + 100
    checkAnswer(sql("SELECT testcat.ns.strlen('abc')"), Row(103) :: Nil)
  }

  test("scalar function: bad static magic method should fallback to non-static") {
    catalog("testcat").asInstanceOf[SupportsNamespaces].createNamespace(Array("ns"), emptyProps)
    addFunction(Identifier.of(Array("ns"), "strlen"),
      new JavaStrLen(new JavaStrLenBadStaticMagic))
    checkAnswer(sql("SELECT testcat.ns.strlen('abc')"), Row(103) :: Nil)
  }

  test("scalar function: no implementation found in Java") {
    catalog("testcat").asInstanceOf[SupportsNamespaces].createNamespace(Array("ns"), emptyProps)
    addFunction(Identifier.of(Array("ns"), "strlen"),
      new JavaStrLen(new JavaStrLenNoImpl))
    checkError(
      exception = intercept[AnalysisException](sql("SELECT testcat.ns.strlen('abc')").collect()),
      condition = "SCALAR_FUNCTION_NOT_FULLY_IMPLEMENTED",
      parameters = Map("scalarFunc" -> "`strlen`"),
      context = ExpectedContext(
        fragment = "testcat.ns.strlen('abc')",
        start = 7,
        stop = 30
      )
    )
  }

  // Checks `strlen` on a literal, which constant folding evaluates, and on a column, which reaches
  // the generated code.
  private def checkStrLen(expected: Int): Unit = {
    checkAnswer(sql("SELECT testcat.ns.strlen('abc')"), Row(expected) :: Nil)
    checkAnswer(sql("SELECT testcat.ns.strlen(CAST(id + 100 AS STRING)) FROM range(2)"),
      Row(expected) :: Row(expected) :: Nil)
  }

  test("SPARK-60783: scalar function inherits produceResult from a superclass") {
    catalog("testcat").asInstanceOf[SupportsNamespaces].createNamespace(Array("ns"), emptyProps)
    addFunction(Identifier.of(Array("ns"), "strlen"), StrLen(StrLenInheritedDefault))
    checkStrLen(3)
  }

  test("SPARK-60783: scalar function inherits produceResult or the magic method in Java") {
    catalog("testcat").asInstanceOf[SupportsNamespaces].createNamespace(Array("ns"), emptyProps)
    Seq[BoundFunction](
      new JavaStrLenInheritedDefault,
      new JavaStrLenInheritedMagic,
      new JavaStrLenInheritedStaticMagic,
      new JavaStrLenInheritedTwice).foreach { fn =>
      addFunction(Identifier.of(Array("ns"), "strlen"), new JavaStrLen(fn))
      checkStrLen(3)
    }
  }

  test("SPARK-60783: a Scala object calls the static magic method of its Java superclass") {
    catalog("testcat").asInstanceOf[SupportsNamespaces].createNamespace(Array("ns"), emptyProps)
    Seq[BoundFunction](
      StrLenObjectStaticMagic,
      StrLenObjectStaticMagicWithDefault).foreach { fn =>
      addFunction(Identifier.of(Array("ns"), "strlen"), StrLen(fn))
      checkStrLen(3)
    }
  }

  test("SPARK-60783: a function's own produceResult takes precedence over an inherited " +
      "magic method") {
    catalog("testcat").asInstanceOf[SupportsNamespaces].createNamespace(Array("ns"), emptyProps)
    addFunction(Identifier.of(Array("ns"), "strlen"),
      new JavaStrLen(new JavaStrLenOwnDefaultOverInheritedMagic))
    checkStrLen(3)
    // the inherited magic method would fail on a null argument, produceResult returns -1
    checkAnswer(sql("SELECT testcat.ns.strlen(CAST(NULL AS STRING))"), Row(-1) :: Nil)
  }

  test("SPARK-60783: scalar function does not use a non-public magic method of a superclass") {
    catalog("testcat").asInstanceOf[SupportsNamespaces].createNamespace(Array("ns"), emptyProps)
    // the inherited magic methods return string length + 100, so 3 means produceResult was used
    Seq[BoundFunction](
      new JavaStrLenInheritedProtectedMagic,
      new JavaStrLenInheritedPrivateStaticMagic,
      new JavaStrLenInheritedPackageStaticMagic).foreach { fn =>
      addFunction(Identifier.of(Array("ns"), "strlen"), new JavaStrLen(fn))
      checkStrLen(3)
    }
  }

  test("SPARK-60783: scalar function whose own class is not public") {
    catalog("testcat").asInstanceOf[SupportsNamespaces].createNamespace(Array("ns"), emptyProps)
    // the methods its own class declares count whatever the visibility of that class, and the
    // generated code calls an inherited magic method on the public class that declares it
    Seq(JavaStrLen.privateDefault(), JavaStrLen.privateInheritedMagic()).foreach { fn =>
      addFunction(Identifier.of(Array("ns"), "strlen"), new JavaStrLen(fn))
      checkStrLen(3)
    }
  }

  test("SPARK-60783: produceResult of a non-public superclass comes before a magic method above") {
    catalog("testcat").asInstanceOf[SupportsNamespaces].createNamespace(Array("ns"), emptyProps)
    // Spark calls produceResult through ScalarFunction, so its class need not be public; the
    // magic method of the public superclass above it returns string length + 100
    addFunction(Identifier.of(Array("ns"), "strlen"),
      new JavaStrLen(new JavaStrLenInheritedPackageDefault))
    checkStrLen(3)
  }

  test("SPARK-60783: a static magic method hides those of the superclasses above it") {
    catalog("testcat").asInstanceOf[SupportsNamespaces].createNamespace(Array("ns"), emptyProps)
    // Java calls the static method of the non-public superclass, which Spark cannot call, so Spark
    // calls none rather than the one of the public superclass above it
    addFunction(Identifier.of(Array("ns"), "strlen"),
      new JavaStrLen(new JavaStrLenHiddenStaticMagic))
    checkError(
      exception = intercept[AnalysisException](sql("SELECT testcat.ns.strlen('abc')").collect()),
      condition = "SCALAR_FUNCTION_NOT_FULLY_IMPLEMENTED",
      parameters = Map("scalarFunc" -> "`strlen`"),
      context = ExpectedContext(
        fragment = "testcat.ns.strlen('abc')",
        start = 7,
        stop = 30
      )
    )
  }

  test("SPARK-60783: an instance magic method of a non-public superclass is called through " +
      "a public one") {
    catalog("testcat").asInstanceOf[SupportsNamespaces].createNamespace(Array("ns"), emptyProps)
    // the call through the public superclass, whose method returns string length + 100, runs the
    // final override below it
    addFunction(Identifier.of(Array("ns"), "strlen"),
      new JavaStrLen(new JavaStrLenInheritedPackageFinalMagic))
    checkStrLen(3)
  }

  test("SPARK-60783: the produceResult forwarder of a Scala superclass does not count") {
    catalog("testcat").asInstanceOf[SupportsNamespaces].createNamespace(Array("ns"), emptyProps)
    // the magic method of a class above the forwarder is called
    addFunction(Identifier.of(Array("ns"), "strlen"), StrLen(StrLenKernelMagic))
    checkStrLen(3)
    // a function that implements neither method fails analysis, as when only its own class is
    // searched
    addFunction(Identifier.of(Array("ns"), "strlen"), StrLen(StrLenInheritedNoImpl))
    checkError(
      exception = intercept[AnalysisException](sql("SELECT testcat.ns.strlen('abc')").collect()),
      condition = "SCALAR_FUNCTION_NOT_FULLY_IMPLEMENTED",
      parameters = Map("scalarFunc" -> "`strlen_inherited_noimpl`"),
      context = ExpectedContext(
        fragment = "testcat.ns.strlen('abc')",
        start = 7,
        stop = 30
      )
    )
  }

  test("SPARK-35390: scalar function w/ bad input types") {
    catalog("testcat").asInstanceOf[SupportsNamespaces].createNamespace(Array("ns"), emptyProps)
    addFunction(Identifier.of(Array("ns"), "strlen"), StrLen(StrLenBadInputTypes))
    checkError(
      exception = intercept[AnalysisException](sql("SELECT testcat.ns.strlen('abc')").collect()),
      condition = "_LEGACY_ERROR_TEMP_1199",
      parameters = Map(
        "bound" -> "strlen_bad_input_types",
        "argsLen" -> "1",
        "inputTypesLen" -> "2"
      ),
      context = ExpectedContext(
        fragment = "testcat.ns.strlen('abc')",
        start = 7,
        stop = 30
      )
    )
  }

  test("SPARK-35390: scalar function w/ mismatch type parameters from magic method") {
    catalog("testcat").asInstanceOf[SupportsNamespaces].createNamespace(Array("ns"), emptyProps)
    addFunction(Identifier.of(Array("ns"), "add"), new JavaLongAdd(new JavaLongAddMismatchMagic))
    checkError(
      exception = intercept[AnalysisException](sql("SELECT testcat.ns.add(1L, 2L)").collect()),
      condition = "SCALAR_FUNCTION_NOT_FULLY_IMPLEMENTED",
      parameters = Map("scalarFunc" -> "`long_add_mismatch_magic`"),
      context = ExpectedContext(
        fragment = "testcat.ns.add(1L, 2L)",
        start = 7,
        stop = 28
      )
    )
  }

  test("SPARK-49549: scalar function w/ mismatch a compatible ScalarFunction#produceResult") {
    case object CharLength extends ScalarFunction[Int] {
      override def inputTypes(): Array[DataType] = Array(StringType)
      override def resultType(): DataType = IntegerType
      override def name(): String = "CHAR_LENGTH"
    }

    catalog("testcat").asInstanceOf[SupportsNamespaces].createNamespace(Array("ns"), emptyProps)
    addFunction(Identifier.of(Array("ns"), "my_strlen"), StrLen(CharLength))
    checkError(
      exception = intercept[SparkUnsupportedOperationException]
        (sql("SELECT testcat.ns.my_strlen('abc')").collect()),
      condition = "SCALAR_FUNCTION_NOT_COMPATIBLE",
      parameters = Map("scalarFunc" -> "`CHAR_LENGTH`")
    )
  }

  test("SPARK-60027: a partition transform over a UDT is refused where a static invoke cannot " +
      "take it") {
    // A user-defined type goes as its `sqlType`, and `resolveScalarFunction` finds the static
    // magic `invoke(long, long)` from the declared types. `StaticInvoke` looks it up again from the
    // arguments' classes, a user-defined type's being `Object`, so the transform is refused. With
    // `BIGINT` arguments, or a function that reads the row with `produceResult`, it is taken.
    class LongUDT extends UserDefinedType[java.lang.Long] {
      override def sqlType: DataType = LongType
      override def serialize(obj: java.lang.Long): Any = obj
      override def deserialize(datum: Any): java.lang.Long = datum.asInstanceOf[java.lang.Long]
      override def userClass: Class[java.lang.Long] = classOf[java.lang.Long]
    }
    def transform(fn: BoundFunction, argumentType: DataType): TransformExpression =
      TransformExpression(fn, Seq(BoundReference(0, argumentType, nullable = true),
        BoundReference(1, argumentType, nullable = true)), BitSet.empty)
    val staticMagic = new JavaLongAddStaticMagic(false)
    assert(transform(staticMagic, new LongUDT).evaluableFunction.isEmpty, "UDT, static invoke")
    Seq(transform(staticMagic, LongType), transform(new JavaLongAddDefault(false), new LongUDT))
      .foreach { t =>
        assert(t.evaluableFunction.isDefined, t)
        assert(t.eval(InternalRow(42L, 58L)) == 100L, t)
      }
  }

  test("SPARK-35390: scalar function w/ type coercion") {
    catalog("testcat").asInstanceOf[SupportsNamespaces].createNamespace(Array("ns"), emptyProps)
    addFunction(Identifier.of(Array("ns"), "add"), new JavaLongAdd(new JavaLongAddDefault(false)))
    addFunction(Identifier.of(Array("ns"), "add2"), new JavaLongAdd(new JavaLongAddMagic(false)))
    addFunction(Identifier.of(Array("ns"), "add3"),
      new JavaLongAdd(new JavaLongAddStaticMagic(false)))
    Seq("add", "add2", "add3").foreach { name =>
      checkAnswer(sql(s"SELECT testcat.ns.$name(42, 58)"), Row(100) :: Nil)
      checkAnswer(sql(s"SELECT testcat.ns.$name(42L, 58)"), Row(100) :: Nil)
      checkAnswer(sql(s"SELECT testcat.ns.$name(42, 58L)"), Row(100) :: Nil)

      val paramIndex = name match {
        case "add" => "first"
        case "add2" => "second"
        case "add3" => "first"
      }

      // can't cast date time interval to long
      val sqlText = s"SELECT testcat.ns.$name(date '2021-06-01' - date '2011-06-01', 93)"
      checkErrorMatchPVals(
        exception = intercept[AnalysisException] {
          sql(sqlText).collect()
        },
        condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
        sqlState = None,
        parameters = Map(
          "sqlExpr" -> ".*",
          "paramIndex" -> paramIndex,
          "inputSql" -> "\"\\(DATE '2021-06-01' - DATE '2011-06-01'\\)\"",
          "inputType" -> "\"INTERVAL DAY\"",
          "requiredType" -> "\"BIGINT\""
        ),
        context = ExpectedContext(
          fragment = s"testcat.ns.$name(date '2021-06-01' - date '2011-06-01', 93)",
          start = 7,
          stop = sqlText.length - 1
        )
      )
    }
  }

  test("SPARK-35389: magic function should handle null arguments") {
    catalog("testcat").asInstanceOf[SupportsNamespaces].createNamespace(Array("ns"), emptyProps)
    addFunction(Identifier.of(Array("ns"), "strlen"), new JavaStrLen(new JavaStrLenMagicNullSafe))
    addFunction(Identifier.of(Array("ns"), "strlen2"),
      new JavaStrLen(new JavaStrLenStaticMagicNullSafe))
    Seq("strlen", "strlen2").foreach { name =>
      checkAnswer(sql(s"SELECT testcat.ns.$name(CAST(NULL as STRING))"), Row(0) :: Nil)
    }
  }

  test("SPARK-35389: magic function should handle null primitive arguments") {
    catalog("testcat").asInstanceOf[SupportsNamespaces].createNamespace(Array("ns"), emptyProps)
    addFunction(Identifier.of(Array("ns"), "add"), new JavaLongAdd(new JavaLongAddMagic(false)))
    addFunction(Identifier.of(Array("ns"), "static_add"),
      new JavaLongAdd(new JavaLongAddMagic(false)))

    Seq("add", "static_add").foreach { name =>
      Seq(true, false).foreach { codegenEnabled =>
        val codeGenFactoryMode = if (codegenEnabled) FALLBACK else NO_CODEGEN

        withSQLConf(SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> codegenEnabled.toString,
          SQLConf.CODEGEN_FACTORY_MODE.key -> codeGenFactoryMode.toString) {

          checkAnswer(sql(s"SELECT testcat.ns.$name(CAST(NULL as BIGINT), 42L)"), Row(null) :: Nil)
          checkAnswer(sql(s"SELECT testcat.ns.$name(42L, CAST(NULL as BIGINT))"), Row(null) :: Nil)
          checkAnswer(sql(s"SELECT testcat.ns.$name(42L, 58L)"), Row(100) :: Nil)
          checkAnswer(sql(s"SELECT testcat.ns.$name(CAST(NULL as BIGINT), CAST(NULL as BIGINT))"),
            Row(null) :: Nil)
        }
      }
    }
  }

  test("bad bound function (neither scalar nor aggregate)") {
    catalog("testcat").asInstanceOf[SupportsNamespaces].createNamespace(Array("ns"), emptyProps)
    addFunction(Identifier.of(Array("ns"), "strlen"), StrLen(BadBoundFunction))

    checkError(
      exception = intercept[AnalysisException](
        sql("SELECT testcat.ns.strlen('abc')")),
      condition = "INVALID_UDF_IMPLEMENTATION",
      parameters = Map(
        "funcName" -> "`bad_bound_func`"),
      context = ExpectedContext(
        fragment = "testcat.ns.strlen('abc')",
        start = 7,
        stop = 30)
    )
  }

  test("aggregate function: lookup int average") {
    import testImplicits._
    val t = "testcat.ns.t"
    withTable(t) {
      addFunction(Identifier.of(Array("ns"), "avg"), IntegralAverage)

      (1 to 100).toDF("i").write.saveAsTable(t)
      checkAnswer(sql(s"SELECT testcat.ns.avg(i) from $t"), Row(50) :: Nil)
    }
  }

  test("aggregate function: lookup long average") {
    import testImplicits._
    val t = "testcat.ns.t"
    withTable(t) {
      addFunction(Identifier.of(Array("ns"), "avg"), IntegralAverage)

      (1L to 100L).toDF("i").write.saveAsTable(t)
      checkAnswer(sql(s"SELECT testcat.ns.avg(i) from $t"), Row(50) :: Nil)
    }
  }

  test("aggregate function: lookup double average in Java") {
    import testImplicits._
    val t = "testcat.ns.t"
    withTable(t) {
      addFunction(Identifier.of(Array("ns"), "avg"), new JavaAverage)

      Seq(1.toDouble, 2.toDouble, 3.toDouble).toDF("i").write.saveAsTable(t)
      checkAnswer(sql(s"SELECT testcat.ns.avg(i) from $t"), Row(2.0) :: Nil)
    }
  }

  test("aggregate function: lookup int average w/ expression") {
    import testImplicits._
    val t = "testcat.ns.t"
    withTable(t) {
      addFunction(Identifier.of(Array("ns"), "avg"), IntegralAverage)

      (1 to 100).toDF("i").write.saveAsTable(t)
      checkAnswer(sql(s"SELECT testcat.ns.avg(i * 10) from $t"), Row(505) :: Nil)
    }
  }

  test("aggregate function: unsupported input type") {
    import testImplicits._
    val t = "testcat.ns.t"
    withTable(t) {
      addFunction(Identifier.of(Array("ns"), "avg"), IntegralAverage)

      Seq(1.toShort, 2.toShort).toDF("i").write.saveAsTable(t)
      checkError(
        exception = intercept[AnalysisException](sql(s"SELECT testcat.ns.avg(i) from $t")),
        condition = "_LEGACY_ERROR_TEMP_1198",
        parameters = Map(
          "unbound" -> "iavg",
          "arguments" -> "smallint",
          "unsupported" -> "Unsupported non-integral type: ShortType"
        ),
        context = ExpectedContext(
          fragment = "testcat.ns.avg(i)",
          start = 7,
          stop = 23
        )
      )
    }
  }

  test("SPARK-62803: V2 functions do not support ORDER BY") {
    import testImplicits._
    val t = "testcat.ns.t"
    withTable(t) {
      addFunction(Identifier.of(Array("ns"), "avg"), IntegralAverage)
      addFunction(Identifier.of(Array("ns"), "strlen"), StrLen(StrLenDefault))

      (1 to 100).toDF("i").write.saveAsTable(t)
      def checkUnsupported(call: String, funcName: String, syntax: String): Unit = {
        checkError(
          exception = intercept[AnalysisException](sql(s"SELECT $call FROM $t")),
          condition = "INVALID_SQL_SYNTAX.FUNCTION_WITH_UNSUPPORTED_SYNTAX",
          parameters = Map("prettyName" -> s"`$funcName`", "syntax" -> syntax),
          context = ExpectedContext(fragment = call, start = 7, stop = 6 + call.length))
      }
      val avgWithinGroup = "testcat.ns.avg(i) WITHIN GROUP (ORDER BY i)"
      val strlenWithinGroup = "testcat.ns.strlen('abc') WITHIN GROUP (ORDER BY i)"

      withSQLConf(SQLConf.LEGACY_V2_FUNCTIONS_IGNORE_ORDERING.key -> "false") {
        checkUnsupported(avgWithinGroup, "iavg", "WITHIN GROUP (ORDER BY ...)")
        checkUnsupported(strlenWithinGroup, "strlen", "WITHIN GROUP (ORDER BY ...)")
      }
      // The legacy setting ignores WITHIN GROUP, as before Spark 4.5.
      withSQLConf(SQLConf.LEGACY_V2_FUNCTIONS_IGNORE_ORDERING.key -> "true") {
        checkAnswer(sql(s"SELECT $avgWithinGroup FROM $t"), Row(50) :: Nil)
        checkAnswer(sql(s"SELECT $strlenWithinGroup FROM $t"), Seq.fill(100)(Row(3)))
      }
      // ORDER BY in the argument list, which earlier versions did not parse, always fails.
      Seq("false", "true").foreach { ignoreOrdering =>
        withSQLConf(SQLConf.LEGACY_V2_FUNCTIONS_IGNORE_ORDERING.key -> ignoreOrdering) {
          checkUnsupported("testcat.ns.avg(i ORDER BY i)", "iavg", "ORDER BY IN THE ARGUMENT LIST")
          checkUnsupported(
            "testcat.ns.strlen('abc' ORDER BY i)", "strlen", "ORDER BY IN THE ARGUMENT LIST")
        }
      }
    }
  }

  test("SPARK-62803: a V2 aggregate sees only the rows of its pivot value") {
    import testImplicits._
    val t = "testcat.ns.t"
    withTable(t) {
      addFunction(Identifier.of(Array("ns"), "count_inputs"), CountInputs)
      Seq((1, 10), (1, 20), (2, 30)).toDF("k", "i").write.saveAsTable(t)
      // sort_array(collect_list(i)) returns an array, so that PIVOT wraps the aggregate inputs.
      def pivoted(): DataFrame = sql(s"SELECT * FROM $t PIVOT (testcat.ns.count_inputs(i) AS n, " +
        "sort_array(collect_list(i)) AS l FOR k IN (1, 2))")
      def v2AggregateFilters(): Seq[Boolean] =
        pivoted().queryExecution.analyzed.flatMap(_.expressions.flatMap(_.collect {
          case a @ AggregateExpression(_: V2Aggregator[_, _], _, _, _, _) => a.filter.isDefined
        }))

      withSQLConf(SQLConf.LEGACY_PIVOT_KEEP_NULLS_OF_OTHER_PIVOT_VALUES.key -> "false") {
        checkAnswer(pivoted(), Row(2L, Seq(10, 20), 1L, Seq(30)) :: Nil)
        assert(v2AggregateFilters() == Seq(true, true))
      }
      withSQLConf(SQLConf.LEGACY_PIVOT_KEEP_NULLS_OF_OTHER_PIVOT_VALUES.key -> "true") {
        // Each pivot value also counts the NULL input of each row of the other one.
        checkAnswer(pivoted(), Row(3L, Seq(10, 20), 3L, Seq(30)) :: Nil)
        assert(v2AggregateFilters() == Seq(false, false))
      }
    }
  }

  test("SPARK-35390: aggregate function w/ type coercion") {
    import testImplicits._

    withTable("t1", "t2") {
      addFunction(Identifier.of(Array("ns"), "avg"), UnboundDecimalAverage)

      (1 to 100).toDF().write.saveAsTable("testcat.ns.t1")
      checkAnswer(sql("SELECT testcat.ns.avg(value) from testcat.ns.t1"),
        Row(BigDecimal(50.5)) :: Nil)

      (1 to 100).map(BigDecimal(_)).toDF().write.saveAsTable("testcat.ns.t2")
      checkAnswer(sql("SELECT testcat.ns.avg(value) from testcat.ns.t2"),
        Row(BigDecimal(50.5)) :: Nil)

      // can't cast interval to decimal
      checkError(
        exception = intercept[AnalysisException] {
          sql("SELECT testcat.ns.avg(*) from values " +
            "(date '2021-06-01' - date '2011-06-01'), (date '2000-01-01' - date '1900-01-01')")
        },
        condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
        parameters = Map(
          "sqlExpr" -> "\"v2aggregator(col1)\"",
          "paramIndex" -> "first",
          "inputSql" -> "\"col1\"",
          "inputType" -> "\"INTERVAL DAY\"",
          "requiredType" -> "\"DECIMAL(38,18)\""
        ),
        context = ExpectedContext(
          fragment = "testcat.ns.avg(*)",
          start = 7,
          stop = 23
        )
      )
    }
  }

  test("SPARK-37957: pass deterministic flag when creating V2 function expression") {
    def checkDeterministic(df: DataFrame): Unit = {
      val result = df.queryExecution.executedPlan.find(_.isInstanceOf[ProjectExec])
      assert(result.isDefined, s"Expect to find ProjectExec")
      assert(!result.get.asInstanceOf[ProjectExec].projectList.exists(_.deterministic),
        "Expect expressions in projectList to be non-deterministic")
    }

    catalog("testcat").asInstanceOf[SupportsNamespaces].createNamespace(Array("ns"), emptyProps)
    Seq(new JavaRandomAddDefault, new JavaRandomAddMagic,
        new JavaRandomAddStaticMagic).foreach { fn =>
      addFunction(Identifier.of(Array("ns"), "rand_add"), new JavaRandomAdd(fn))
      checkDeterministic(sql("SELECT testcat.ns.rand_add(42)"))
    }

    // A function call is non-deterministic if one of its arguments is non-deterministic
    Seq(new JavaLongAddDefault(true), new JavaLongAddMagic(true),
        new JavaLongAddStaticMagic(true)).foreach { fn =>
      addFunction(Identifier.of(Array("ns"), "add"), new JavaLongAdd(fn))
      addFunction(Identifier.of(Array("ns"), "rand_add"),
        new JavaRandomAdd(new JavaRandomAddDefault))
      checkDeterministic(sql("SELECT testcat.ns.add(10, testcat.ns.rand_add(42))"))
    }
  }

  test("SPARK-44930: Fold deterministic ApplyFunctionExpression") {
    catalog("testcat").asInstanceOf[SupportsNamespaces].createNamespace(Array("ns"), emptyProps)
    addFunction(Identifier.of(Array("ns"), "strlen"), StrLen(StrLenDefault))

    val df1 = sql("SELECT testcat.ns.strlen('abc') as col1")
    val df2 = sql("SELECT 3 as col1")
    comparePlans(df1.queryExecution.optimizedPlan, df2.queryExecution.optimizedPlan)
    checkAnswer(df1, Row(3) :: Nil)
  }

  test("simple function") {
    catalog("testcat").asInstanceOf[SupportsNamespaces].createNamespace(Array("ns"), emptyProps)
    addFunction(Identifier.of(Array("ns"), "simple_strlen"), SimpleStrLen)
    checkAnswer(sql("SELECT testcat.ns.simple_strlen('abc')"), Row(3) :: Nil)
    checkAnswer(sql("SELECT testcat.ns.simple_strlen('hello world')"), Row(11) :: Nil)
  }

  test("SPARK-55982: function should not resolve after namespace is dropped") {
    withNamespace("testcat.dropns") {
      val cat = catalog("testcat").asInstanceOf[InMemoryCatalog]
      cat.createNamespace(Array("dropns"), new java.util.HashMap[String, String]())
      addFunction(Identifier.of(Array("dropns"), "strlen"), SimpleStrLen)
      checkAnswer(sql("SELECT testcat.dropns.strlen('abc')"), Row(3) :: Nil)
      sql("DROP NAMESPACE testcat.dropns CASCADE")
      checkError(
        exception = intercept[AnalysisException] {
          sql("SELECT testcat.dropns.strlen('abc')").collect()
        },
        condition = "UNRESOLVED_ROUTINE",
        parameters = Map(
          "routineName" -> "`testcat`.`dropns`.`strlen`",
          "searchPath" -> "[`system`.`builtin`, `system`.`session`, `spark_catalog`.`default`]"),
        context = ExpectedContext(
          fragment = "testcat.dropns.strlen('abc')",
          start = 7,
          stop = 34))
    }
  }
}

case object SimpleStrLen extends SimpleFunction with ScalarFunction[Int] {
  override def inputTypes(): Array[DataType] = Array(StringType)
  override def resultType(): DataType = IntegerType
  override def name(): String = "simple_strlen"
  override def description(): String = "simple string length function"

  override def produceResult(input: InternalRow): Int = {
    val s = input.getString(0)
    s.length
  }
}

case object StrLenDefault extends ScalarFunction[Int] {
  override def inputTypes(): Array[DataType] = Array(StringType)
  override def resultType(): DataType = IntegerType
  override def name(): String = "strlen_default"

  override def produceResult(input: InternalRow): Int = {
    val s = input.getString(0)
    s.length
  }
}

case object StrLenMagic extends ScalarFunction[Int] {
  override def inputTypes(): Array[DataType] = Array(StringType)
  override def resultType(): DataType = IntegerType
  override def name(): String = "strlen_magic"

  def invoke(input: UTF8String): Int = {
    input.toString.length
  }
}

case object StrLenBadMagic extends ScalarFunction[Int] {
  override def inputTypes(): Array[DataType] = Array(StringType)
  override def resultType(): DataType = IntegerType
  override def name(): String = "strlen_bad_magic"

  def invoke(input: String): Int = {
    input.length
  }
}

case object StrLenBadMagicWithDefault extends ScalarFunction[Int] {
  override def inputTypes(): Array[DataType] = Array(StringType)
  override def resultType(): DataType = IntegerType
  override def name(): String = "strlen_bad_magic"

  def invoke(input: String): Int = {
    input.length
  }

  override def produceResult(input: InternalRow): Int = {
    val s = input.getString(0)
    s.length
  }
}

abstract class StrLenDefaultBase extends ScalarFunction[Int] {
  override def inputTypes(): Array[DataType] = Array(StringType)
  override def resultType(): DataType = IntegerType

  override def produceResult(input: InternalRow): Int = {
    val s = input.getString(0)
    s.length
  }
}

// inherits produceResult from StrLenDefaultBase
case object StrLenInheritedDefault extends StrLenDefaultBase {
  override def name(): String = "strlen_inherited_default"
}

// inherits a static magic method from a Java superclass; a Scala object's mirror class has no
// forwarder for it, so Spark calls it on the superclass
case object StrLenObjectStaticMagic extends JavaStrLenStaticMagicBase

// also implements produceResult itself, which takes precedence over the inherited magic method
case object StrLenObjectStaticMagicWithDefault extends JavaStrLenStaticMagicBase {
  override def produceResult(input: InternalRow): Integer = input.getString(0).length
}

// not a ScalarFunction: a class whose magic method a function inherits
class StrLenKernel {
  def invoke(s: UTF8String): Int = s.numChars()
}

// extends ScalarFunction itself, so scalac gives it a forwarder to the default produceResult
abstract class StrLenOverKernel extends StrLenKernel with ScalarFunction[Int] {
  override def inputTypes(): Array[DataType] = Array(StringType)
  override def resultType(): DataType = IntegerType
}

// inherits the magic method of StrLenKernel, which the forwarder in between does not hide
case object StrLenKernelMagic extends StrLenOverKernel {
  override def name(): String = "strlen_kernel_magic"
}

// extends ScalarFunction itself and implements neither method
abstract class StrLenNoImplBase extends ScalarFunction[Int] {
  override def inputTypes(): Array[DataType] = Array(StringType)
  override def resultType(): DataType = IntegerType
}

case object StrLenInheritedNoImpl extends StrLenNoImplBase {
  override def name(): String = "strlen_inherited_noimpl"
}

case object StrLenNoImpl extends ScalarFunction[Int] {
  override def inputTypes(): Array[DataType] = Array(StringType)
  override def resultType(): DataType = IntegerType
  override def name(): String = "strlen_noimpl"
}

// input type doesn't match arguments accepted by `UnboundFunction.bind`
case object StrLenBadInputTypes extends ScalarFunction[Int] {
  override def inputTypes(): Array[DataType] = Array(StringType, IntegerType)
  override def resultType(): DataType = IntegerType
  override def name(): String = "strlen_bad_input_types"
}

case object BadBoundFunction extends BoundFunction {
  override def inputTypes(): Array[DataType] = Array(StringType)
  override def resultType(): DataType = IntegerType
  override def name(): String = "bad_bound_func"
}

object UnboundDecimalAverage extends UnboundFunction {
  override def name(): String = "decimal_avg"

  override def bind(inputType: StructType): BoundFunction = {
    if (inputType.fields.length > 1) {
      throw new UnsupportedOperationException("Too many arguments")
    }

    // put interval type here for testing purpose
    inputType.fields(0).dataType match {
      case _: NumericType | _: DayTimeIntervalType => DecimalAverage
      case dataType =>
        throw new UnsupportedOperationException(s"Unsupported input type: $dataType")
    }
  }

  override def description(): String =
    "decimal_avg: produces an average using decimal division"
}

object DecimalAverage extends AggregateFunction[(Decimal, Int), Decimal] {
  override def name(): String = "decimal_avg"
  override def inputTypes(): Array[DataType] = Array(DecimalType.SYSTEM_DEFAULT)
  override def resultType(): DataType = DecimalType.SYSTEM_DEFAULT

  override def newAggregationState(): (Decimal, Int) = (Decimal.ZERO, 0)

  override def update(state: (Decimal, Int), input: InternalRow): (Decimal, Int) = {
    if (input.isNullAt(0)) {
      state
    } else {
      val l = input.getDecimal(0, DecimalType.SYSTEM_DEFAULT.precision,
        DecimalType.SYSTEM_DEFAULT.scale)
      state match {
        case (_, d) if d == 0 =>
          (l, 1)
        case (total, count) =>
          (total + l, count + 1)
      }
    }
  }

  override def merge(leftState: (Decimal, Int), rightState: (Decimal, Int)): (Decimal, Int) = {
    (leftState._1 + rightState._1, leftState._2 + rightState._2)
  }

  override def produceResult(state: (Decimal, Int)): Decimal = state._1 / Decimal(state._2)
}

object NoImplAverage extends UnboundFunction {
  override def name(): String = "no_impl_avg"
  override def description(): String = name()

  override def bind(inputType: StructType): BoundFunction = {
    throw SparkUnsupportedOperationException()
  }
}
