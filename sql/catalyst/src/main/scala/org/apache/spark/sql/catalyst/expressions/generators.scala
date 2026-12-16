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

package org.apache.spark.sql.catalyst.expressions

import scala.collection.mutable
import scala.jdk.CollectionConverters.CollectionHasAsScala

import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.{CatalystTypeConverters, InternalRow}
import org.apache.spark.sql.catalyst.analysis.{ExpressionBuilder, GeneratorBuilder, MultiAlias}
import org.apache.spark.sql.catalyst.analysis.TypeCheckResult
import org.apache.spark.sql.catalyst.analysis.TypeCheckResult.DataTypeMismatch
import org.apache.spark.sql.catalyst.expressions.Cast._
import org.apache.spark.sql.catalyst.expressions.codegen._
import org.apache.spark.sql.catalyst.expressions.codegen.Block._
import org.apache.spark.sql.catalyst.plans.logical.{FunctionSignature, GapFillMethod, InputParameter}
import org.apache.spark.sql.catalyst.trees.TreePattern.{GAP_FILL_ROWS, GENERATOR, TreePattern}
import org.apache.spark.sql.catalyst.util.{ArrayData, CollationFactory, MapData}
import org.apache.spark.sql.catalyst.util.SQLKeywordUtils._
import org.apache.spark.sql.errors.{QueryCompilationErrors, QueryExecutionErrors}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String

/**
 * An expression that produces zero or more rows given a single input row.
 *
 * Generators produce multiple output rows instead of a single value like other expressions,
 * and thus they must have a schema to associate with the rows that are output.
 *
 * However, unlike row producing relational operators, which are either leaves or determine their
 * output schema functionally from their input, generators can contain other expressions that
 * might result in their modification by rules.  This structure means that they might be copied
 * multiple times after first determining their output schema. If a new output schema is created for
 * each copy references up the tree might be rendered invalid. As a result generators must
 * instead define a function `makeOutput` which is called only once when the schema is first
 * requested.  The attributes produced by this function will be automatically copied anytime rules
 * result in changes to the Generator or its children.
 */
trait Generator extends Expression {

  override def dataType: DataType = ArrayType(elementSchema)

  override def foldable: Boolean = false

  override def nullable: Boolean = false

  protected override val nodePatterns: Seq[TreePattern] = Seq(GENERATOR)

  /**
   * The output element schema.
   */
  def elementSchema: StructType

  /** Should be implemented by child classes to perform specific Generators. */
  override def eval(input: InternalRow): IterableOnce[InternalRow]

  /**
   * Notifies that there are no more rows to process, clean up code, and additional
   * rows can be made here.
   */
  def terminate(): IterableOnce[InternalRow] = Nil

  /**
   * Whether [[terminate]] may produce rows, i.e. rows emitted after the last input row with no
   * input row to pair them with. Only generators that override [[terminate]] to return rows (a
   * Hive UDTF forwarding rows from `close()` is the only built-in case) should set this. It lets a
   * rule that would otherwise pair every generated row with an input row (for example by widening
   * [[org.apache.spark.sql.execution.GenerateExec]]'s `requiredChildOutput`) leave such a generator
   * alone, so its terminate rows are not routed onto a branch that reads a missing input row.
   */
  def mayProduceRowsOnTerminate: Boolean = false

  /**
   * Check if this generator supports code generation.
   */
  def supportCodegen: Boolean = !isInstanceOf[CodegenFallback]
}

/**
 * A collection producing [[Generator]]. This trait provides a different path for code generation,
 * by allowing code generation to return either an [[ArrayData]] or a [[MapData]] object.
 */
trait CollectionGenerator extends Generator {
  /** The position of an element within the collection should also be returned. */
  def position: Boolean

  /** Rows will be inlined during generation. */
  def inline: Boolean

  /** The type of the returned collection object. */
  def collectionType: DataType = dataType
}

/**
 * A generator that produces its output using the provided lambda function.
 */
case class UserDefinedGenerator(
    elementSchema: StructType,
    function: Row => IterableOnce[InternalRow],
    children: Seq[Expression])
  extends Generator with CodegenFallback {

  @transient private[this] var convertToScala: (InternalRow) => Row = _
  @transient private lazy val inputExpressions = children.toArray

  private def initializeConverters(): Unit = {
    convertToScala = {
      val inputSchema = StructType(children.map { e =>
        StructField(e.simpleString(SQLConf.get.maxToStringFields), e.dataType, nullable = true)
      })
      CatalystTypeConverters.createToScalaConverter(inputSchema)
    }.asInstanceOf[InternalRow => Row]
  }

  override def eval(input: InternalRow): IterableOnce[InternalRow] = {
    if (convertToScala == null) {
      initializeConverters()
    }
    // GenerateExec initializes these children for the partition. A projection would fresh-copy
    // stateful expressions without initializing the copies. Fill the final array directly to
    // avoid creating an intermediate collection for each row.
    val expressions = inputExpressions
    val outputArray = new Array[Any](expressions.length)
    var i = 0
    while (i < expressions.length) {
      outputArray(i) = expressions(i).eval(input)
      i += 1
    }
    val inputRow = new GenericInternalRow(outputArray)
    // Convert the objects into Scala Type before calling function, we need schema to support UDT
    function(convertToScala(inputRow))
  }

  override def toString: String = s"UserDefinedGenerator(${children.mkString(",")})"

  override protected def withNewChildrenInternal(
    newChildren: IndexedSeq[Expression]): UserDefinedGenerator = copy(children = newChildren)
}

/**
 * Separate v1, ..., vk into n rows. Each row will have k/n columns. n must be constant.
 * {{{
 *   SELECT stack(2, 1, 2, 3) ->
 *   1      2
 *   3      NULL
 * }}}
 */
// scalastyle:off line.size.limit line.contains.tab
@ExpressionDescription(
  usage = "_FUNC_(n, expr1, ..., exprk) - Separates `expr1`, ..., `exprk` into `n` rows. Uses column names col0, col1, etc. by default unless specified otherwise.",
  arguments = """
    Arguments:
      * n - The number of rows to separate the expressions into. Must be a
          positive integer literal.
      * exprN - The expressions to separate into rows. Their values are laid out
          row-major across the `n` output rows.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(2, 1, 2, 3);
       1	2
       3	NULL
  """,
  since = "2.0.0",
  group = "generator_funcs")
// scalastyle:on line.size.limit line.contains.tab
case class Stack(children: Seq[Expression]) extends Generator {

  private lazy val numRows = children.head.eval().asInstanceOf[Int]
  private lazy val numFields = Math.ceil((children.length - 1.0) / numRows).toInt

  /**
   * Return true iff the first child exists and has a foldable IntegerType.
   */
  def hasFoldableNumRows: Boolean = {
    children.nonEmpty && children.head.dataType == IntegerType && children.head.foldable
  }

  override def checkInputDataTypes(): TypeCheckResult = {
    if (children.length <= 1) {
      throw QueryCompilationErrors.wrongNumArgsError(
        toSQLId(prettyName), Seq("> 1"), children.length
      )
    } else if (children.head.dataType != IntegerType) {
      DataTypeMismatch(
        errorSubClass = "UNEXPECTED_INPUT_TYPE",
        messageParameters = Map(
          "paramIndex" -> ordinalNumber(0),
          "requiredType" -> toSQLType(IntegerType),
          "inputSql" -> toSQLExpr(children.head),
          "inputType" -> toSQLType(children.head.dataType))
      )
    } else if (!children.head.foldable) {
      DataTypeMismatch(
        errorSubClass = "NON_FOLDABLE_INPUT",
        messageParameters = Map(
          "inputName" -> toSQLId("n"),
          "inputType" -> toSQLType(IntegerType),
          "inputExpr" -> toSQLExpr(children.head)
        )
      )
    } else if (numRows < 1) {
      DataTypeMismatch(
        errorSubClass = "VALUE_OUT_OF_RANGE",
        messageParameters = Map(
          "exprName" -> toSQLId("n"),
          "valueRange" -> s"(0, ${Int.MaxValue}]",
          "currentValue" -> toSQLValue(numRows, children.head.dataType)
        )
      )
    } else {
      for (i <- 1 until children.length) {
        val j = (i - 1) % numFields
        if (children(i).dataType != elementSchema.fields(j).dataType) {
          return DataTypeMismatch(
            errorSubClass = "STACK_COLUMN_DIFF_TYPES",
            messageParameters = Map(
              "columnIndex" -> j.toString,
              "leftParamIndex" -> (j + 1).toString,
              "leftType" -> toSQLType(elementSchema.fields(j).dataType),
              "rightParamIndex" -> i.toString,
              "rightType" -> toSQLType(children(i).dataType)
            )
          )
        }
      }
      TypeCheckResult.TypeCheckSuccess
    }
  }

  def findDataType(index: Int): DataType = {
    // Find the first data type except NullType.
    val firstDataIndex = ((index - 1) % numFields) + 1
    for (i <- firstDataIndex until children.length by numFields) {
      if (children(i).dataType != NullType) {
        return children(i).dataType
      }
    }
    // If all values of the column are NullType, use it.
    NullType
  }

  override def elementSchema: StructType =
    StructType(children.tail.take(numFields).zipWithIndex.map {
      case (e, index) => StructField(s"col$index", e.dataType)
    })

  override def eval(input: InternalRow): IterableOnce[InternalRow] = {
    val values = children.tail.map(_.eval(input)).toArray

    import org.apache.spark.util.ArrayImplicits._
    for (row <- 0 until numRows) yield {
      val fields = new Array[Any](numFields)
      for (col <- 0 until numFields) {
        val index = row * numFields + col
        fields.update(col, if (index < values.length) values(index) else null)
      }
      InternalRow(fields.toImmutableArraySeq: _*)
    }
  }

  /**
   * Only support code generation when stack produces 50 rows or less.
   */
  override def supportCodegen: Boolean = numRows <= 50

  override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    // Rows - we write these into an array.
    val rowData = ctx.addMutableState("InternalRow[]", "rows",
      v => s"$v = new InternalRow[$numRows];")
    val values = children.tail
    val dataTypes = values.take(numFields).map(_.dataType)
    val code = ctx.splitExpressionsWithCurrentInputs(Seq.tabulate(numRows) { row =>
      val fields = Seq.tabulate(numFields) { col =>
        val index = row * numFields + col
        if (index < values.length) values(index) else Literal(null, dataTypes(col))
      }
      val eval = CreateStruct(fields).genCode(ctx)
      s"${eval.code}\n$rowData[$row] = ${eval.value};"
    })

    // Create the collection.
    val wrapperClass = classOf[mutable.ArraySeq[_]].getName
    ev.copy(code =
      code"""
         |$code
         |$wrapperClass<InternalRow> ${ev.value} = $wrapperClass$$.MODULE$$.make($rowData);
       """.stripMargin, isNull = FalseLiteral)
  }

  override protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]): Stack =
    copy(children = newChildren)
}

/**
 * Replicate the row N times. N is specified as the first argument to the function.
 * This is an internal function solely used by optimizer to rewrite EXCEPT ALL AND
 * INTERSECT ALL queries.
 */
case class ReplicateRows(children: Seq[Expression]) extends Generator with CodegenFallback {
  private lazy val numColumns = children.length - 1 // remove the multiplier value from output.

  override def elementSchema: StructType =
    StructType(children.tail.zipWithIndex.map {
      case (e, index) => StructField(s"col$index", e.dataType)
    })

  override def eval(input: InternalRow): IterableOnce[InternalRow] = {
    val numRows = children.head.eval(input).asInstanceOf[Long]
    val values = children.tail.map(_.eval(input)).toArray

    import org.apache.spark.util.ArrayImplicits._
    Range.Long(0, numRows, 1).map { _ =>
      val fields = new Array[Any](numColumns)
      for (col <- 0 until numColumns) {
        fields.update(col, values(col))
      }
      InternalRow(fields.toImmutableArraySeq: _*)
    }
  }

  override protected def withNewChildrenInternal(
    newChildren: IndexedSeq[Expression]): ReplicateRows = copy(children = newChildren)
}

/**
 * The generator of the GAP FILL relation operator. For each input row it makes that row and the
 * rows that GAP FILL adds next to it, from the row alone: its time and values, and `neighbors`,
 * the struct that [[GapFillNeighbors]] computes for the row over its series. Its Generate keeps
 * only the partition columns of its input, so they pass through to every row it makes.
 *
 * Its children are, in this order, `neighbors`, the time column, the value columns (the input
 * columns other than the partition and time columns), the clause values from `binWidth` to
 * `maxGap`, and the CONSTANT values of `fillMethods`, which has one method per value column. When
 * the input sets the time or a value column to a constant, FoldablePropagation can replace that
 * column here with the constant, so these children are not always attributes. Each row it makes
 * has the time column, the value columns, and then BIN_START and IS_GENERATED when they are asked
 * for. The clause values and the CONSTANT values are literals once the Finish Analysis batch of
 * the optimizer has run. `alignTo`, `rangeStart` and `rangeEnd` have the type of the time column.
 * `timeZoneId` is the session time zone for a TIMESTAMP time column, so that bins of a day or more
 * get the same grid as TIME_BUCKET.
 */
case class GapFillRows(
    neighbors: Expression,
    timeColumn: Expression,
    valueColumns: Seq[Expression],
    fillMethods: Seq[GapFillMethod],
    binWidth: Expression,
    alignTo: Expression,
    rangeStart: Option[Expression],
    rangeEnd: Option[Expression],
    maxGap: Option[Expression],
    outputBinStart: Boolean,
    outputIsGenerated: Boolean,
    timeZoneId: Option[String]) extends Generator {

  protected override val nodePatterns: Seq[TreePattern] = Seq(GENERATOR, GAP_FILL_ROWS)

  override def children: Seq[Expression] =
    neighbors +: ((timeColumn +: valueColumns) ++
      (binWidth +: alignTo +: (rangeStart ++ rangeEnd ++ maxGap).toSeq) ++
      fillMethods.collect { case GapFillMethod.Constant(value) => value })

  override def elementSchema: StructType = {
    // A CONSTANT column has the type of its value, which can allow a NULL inside an ARRAY, MAP
    // or STRUCT where the input column allows none.
    val types = timeColumn.dataType +: valueColumns.zip(fillMethods).map {
      case (_, GapFillMethod.Constant(value)) => value.dataType
      case (column, _) => column.dataType
    }
    val columns = types.zipWithIndex.map {
      case (dataType, index) => StructField(s"col$index", dataType)
    }
    StructType(columns ++
      Option.when(outputBinStart)(StructField("bin_start", timeColumn.dataType)) ++
      Option.when(outputIsGenerated)(StructField("is_generated", BooleanType, nullable = false)))
  }

  final override def eval(input: InternalRow = null): IterableOnce[InternalRow] =
    throw QueryExecutionErrors.cannotEvaluateExpressionError(this)

  final override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode =
    throw QueryExecutionErrors.cannotGenerateCodeForExpressionError(this)

  override protected def withNewChildrenInternal(
      newChildren: IndexedSeq[Expression]): GapFillRows = {
    val (newColumns, newValues) = newChildren.tail.splitAt(valueColumns.length + 1)
    val values = newValues.iterator
    val newBinWidth = values.next()
    val newAlignTo = values.next()
    val newRangeStart = rangeStart.map(_ => values.next())
    val newRangeEnd = rangeEnd.map(_ => values.next())
    val newMaxGap = maxGap.map(_ => values.next())
    copy(
      neighbors = newChildren.head,
      timeColumn = newColumns.head,
      valueColumns = newColumns.tail,
      binWidth = newBinWidth,
      alignTo = newAlignTo,
      rangeStart = newRangeStart,
      rangeEnd = newRangeEnd,
      maxGap = newMaxGap,
      fillMethods = fillMethods.map {
        case GapFillMethod.Constant(_) => GapFillMethod.Constant(values.next())
        case method => method
      })
  }
}

/**
 * Wrapper around another generator to specify outer behavior. This is used to implement functions
 * such as explode_outer. This expression gets replaced during analysis.
 */
case class GeneratorOuter(child: Generator) extends UnaryExpression with Generator {
  final override def eval(input: InternalRow = null): IterableOnce[InternalRow] =
    throw QueryExecutionErrors.cannotEvaluateExpressionError(this)

  final override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode =
    throw QueryExecutionErrors.cannotGenerateCodeForExpressionError(this)

  override def elementSchema: StructType = child.elementSchema

  override lazy val resolved: Boolean = false

  override protected def withNewChildInternal(newChild: Expression): GeneratorOuter =
    copy(child = newChild.asInstanceOf[Generator])
}

/**
 * Wrapper around another generator that adds a column that is true on every row the generator
 * returns, including the rows of `terminate()`. In an outer `Generate`, the NULL-padded row of an
 * input row for which the generator returns no rows has NULL in that column, which tells it apart
 * from a generated row whose values are NULL. `OptimizeOneRowRelationSubquery` uses it to inline a
 * left outer lateral join over a generator whose rows no column marks, when the projection computes
 * values that are not NULL on that row or evaluates inputs that can fail on it, such as `coalesce`,
 * a literal, an outer column, a Python UDF or an expression with an input that can fail. The rows
 * of explode, posexplode, inline, variant_explode and unnest are marked by a column they declare
 * not nullable whose type has no struct. An explode or inline without one becomes a posexplode,
 * whose position marks them, and an unnest without one an unnest with ordinality, whose
 * ordinality marks them. So only other generators, such as UDTFs, are wrapped.
 */
case class GeneratedRowMarker(child: Generator)
  extends UnaryExpression with Generator with CodegenFallback {

  override def elementSchema: StructType =
    child.elementSchema.add(GeneratedRowMarker.columnName, BooleanType, nullable = false)

  private def withMarker(rows: IterableOnce[InternalRow]): IterableOnce[InternalRow] = {
    val marked = new JoinedRow
    rows.iterator.map(marked(_, GeneratedRowMarker.markerRow))
  }

  override def eval(input: InternalRow): IterableOnce[InternalRow] = withMarker(child.eval(input))

  override def terminate(): IterableOnce[InternalRow] = withMarker(child.terminate())

  override protected def withNewChildInternal(newChild: Expression): GeneratedRowMarker =
    copy(child = newChild.asInstanceOf[Generator])
}

object GeneratedRowMarker {
  val columnName: String = "__generated_row"

  private val markerRow: InternalRow = InternalRow(true)
}

/**
 * Extracts the parts of a generator item, as ExtractGenerator plans it: a [[Generator]], optionally
 * wrapped in [[GeneratorOuter]], and then optionally in a [[MultiAlias]] that names its output
 * columns. Returns the generator inside any GeneratorOuter, the MultiAlias names (None without a
 * MultiAlias), and whether the generator is outer. Neither wrapper reports itself resolved, so
 * callers test the returned generator instead.
 */
object GeneratorItem {
  def unapply(e: Expression): Option[(Generator, Option[Seq[String]], Boolean)] = e match {
    case MultiAlias(child, names) => unwrapOuter(child).map { case (g, outer) =>
      (g, Some(names), outer)
    }
    case _ => unwrapOuter(e).map { case (g, outer) => (g, None, outer) }
  }

  // GeneratorOuter is itself a Generator, so it must be matched first.
  private def unwrapOuter(e: Expression): Option[(Generator, Boolean)] = e match {
    case GeneratorOuter(g) => Some((g, true))
    case g: Generator => Some((g, false))
    case _ => None
  }
}

/**
 * A base class for [[Explode]] and [[PosExplode]].
 */
abstract class ExplodeBase extends UnaryExpression with CollectionGenerator with Serializable {
  override val inline: Boolean = false

  override def checkInputDataTypes(): TypeCheckResult = child.dataType match {
    case _: ArrayType | _: MapType =>
      TypeCheckResult.TypeCheckSuccess
    case _ =>
      DataTypeMismatch(
        errorSubClass = "UNEXPECTED_INPUT_TYPE",
        messageParameters = Map(
          "paramIndex" -> ordinalNumber(0),
          "requiredType" -> toSQLType(TypeCollection(ArrayType, MapType)),
          "inputSql" -> toSQLExpr(child),
          "inputType" -> toSQLType(child.dataType))
      )
  }

  // hive-compatible default alias for explode function ("col" for array, "key", "value" for map)
  override def elementSchema: StructType = child.dataType match {
    case ArrayType(et, containsNull) =>
      if (position) {
        new StructType()
          .add("pos", IntegerType, nullable = false)
          .add("col", et, containsNull)
      } else {
        new StructType()
          .add("col", et, containsNull)
      }
    case MapType(kt, vt, valueContainsNull) =>
      if (position) {
        new StructType()
          .add("pos", IntegerType, nullable = false)
          .add("key", kt, nullable = false)
          .add("value", vt, valueContainsNull)
      } else {
        new StructType()
          .add("key", kt, nullable = false)
          .add("value", vt, valueContainsNull)
      }
  }

  override def eval(input: InternalRow): IterableOnce[InternalRow] = {
    child.dataType match {
      case ArrayType(et, _) =>
        val inputArray = child.eval(input).asInstanceOf[ArrayData]
        if (inputArray == null) {
          Nil
        } else {
          val rows = new Array[InternalRow](inputArray.numElements())
          inputArray.foreach(et, (i, e) => {
            rows(i) = if (position) InternalRow(i, e) else InternalRow(e)
          })
          rows
        }
      case MapType(kt, vt, _) =>
        val inputMap = child.eval(input).asInstanceOf[MapData]
        if (inputMap == null) {
          Nil
        } else {
          val rows = new Array[InternalRow](inputMap.numElements())
          var i = 0
          inputMap.foreach(kt, vt, (k, v) => {
            rows(i) = if (position) InternalRow(i, k, v) else InternalRow(k, v)
            i += 1
          })
          rows
        }
    }
  }

  override def collectionType: DataType = child.dataType

  override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    child.genCode(ctx)
  }
}

/**
 * Given an input array produces a sequence of rows for each value in the array.
 *
 * {{{
 *   SELECT explode(array(10,20)) ->
 *   10
 *   20
 * }}}
 */
case class Explode(child: Expression) extends ExplodeBase {
  override val position: Boolean = false
  override protected def withNewChildInternal(newChild: Expression): Explode =
    copy(child = newChild)
}

trait ExplodeGeneratorBuilderBase extends GeneratorBuilder {
  override def functionSignature: Option[FunctionSignature] =
    Some(FunctionSignature(Seq(InputParameter("collection"))))
  override def buildGenerator(funcName: String, expressions: Seq[Expression]): Generator = {
    assert(expressions.size == 1)
    Explode(expressions(0))
  }
}

// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = "_FUNC_(expr) - Separates the elements of array `expr` into multiple rows, or the elements of map `expr` into multiple rows and columns. Unless specified otherwise, uses the default column name `col` for elements of the array or `key` and `value` for the elements of the map.",
  arguments = """
    Arguments:
      * expr - An array or map expression whose elements are separated into rows.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(array(10, 20));
       10
       20
      > SELECT _FUNC_(collection => array(10, 20));
       10
       20
  """,
  since = "1.0.0",
  group = "generator_funcs")
// scalastyle:on line.size.limit
object ExplodeExpressionBuilder extends ExpressionBuilder {
  override def functionSignature: Option[FunctionSignature] =
    Some(FunctionSignature(Seq(InputParameter("collection"))))

  override def build(funcName: String, expressions: Seq[Expression]) : Expression =
    Explode(expressions(0))
}

// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = "_FUNC_(expr) - Separates the elements of array `expr` into multiple rows, or the elements of map `expr` into multiple rows and columns. Unless specified otherwise, uses the default column name `col` for elements of the array or `key` and `value` for the elements of the map.",
  examples = """
    Examples:
      > SELECT * FROM _FUNC_(array(10, 20));
       10
       20
      > SELECT * FROM _FUNC_(collection => array(10, 20));
       10
       20
  """,
  since = "3.4.0",
  group = "generator_funcs")
// scalastyle:on line.size.limit
object ExplodeGeneratorBuilder extends ExplodeGeneratorBuilderBase {
  override def isOuter: Boolean = false
}

// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = "_FUNC_(expr) - Separates the elements of array `expr` into multiple rows, or the elements of map `expr` into multiple rows and columns. Unless specified otherwise, uses the default column name `col` for elements of the array or `key` and `value` for the elements of the map.",
  examples = """
    Examples:
      > SELECT * FROM _FUNC_(array(10, 20));
       10
       20
      > SELECT * FROM _FUNC_(collection => array(10, 20));
       10
       20
  """,
  since = "3.4.0",
  group = "generator_funcs")
// scalastyle:on line.size.limit
object ExplodeOuterGeneratorBuilder extends ExplodeGeneratorBuilderBase {
  override def isOuter: Boolean = true
}

/**
 * Given an input array produces a sequence of rows for each position and value in the array.
 *
 * {{{
 *   SELECT posexplode(array(10,20)) ->
 *   0  10
 *   1  20
 * }}}
 */
case class PosExplode(child: Expression) extends ExplodeBase {
  override val position = true
  override protected def withNewChildInternal(newChild: Expression): PosExplode =
    copy(child = newChild)
}

trait PosExplodeGeneratorBuilderBase extends GeneratorBuilder {
  override def functionSignature: Option[FunctionSignature] =
    Some(FunctionSignature(Seq(InputParameter("collection"))))
  override def buildGenerator(funcName: String, expressions: Seq[Expression]): Generator = {
    assert(expressions.size == 1)
    PosExplode(expressions(0))
  }
}

// scalastyle:off line.size.limit line.contains.tab
@ExpressionDescription(
  usage = "_FUNC_(expr) - Separates the elements of array `expr` into multiple rows with positions, or the elements of map `expr` into multiple rows and columns with positions. Unless specified otherwise, uses the column name `pos` for position, `col` for elements of the array or `key` and `value` for elements of the map.",
  arguments = """
    Arguments:
      * expr - An array or map expression whose elements are separated into rows,
          each paired with its position.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(array(10,20));
       0	10
       1	20
      > SELECT _FUNC_(collection => array(10,20));
       0	10
       1	20
  """,
  since = "2.0.0",
  group = "generator_funcs")
// scalastyle:on line.size.limit line.contains.tab
object PosExplodeExpressionBuilder extends ExpressionBuilder {
  override def functionSignature: Option[FunctionSignature] =
    Some(FunctionSignature(Seq(InputParameter("collection"))))

  override def build(funcName: String, expressions: Seq[Expression]) : Expression =
    PosExplode(expressions(0))
}

// scalastyle:off line.size.limit line.contains.tab
@ExpressionDescription(
  usage = "_FUNC_(expr) - Separates the elements of array `expr` into multiple rows with positions, or the elements of map `expr` into multiple rows and columns with positions. Unless specified otherwise, uses the column name `pos` for position, `col` for elements of the array or `key` and `value` for elements of the map.",
  examples = """
    Examples:
      > SELECT * FROM _FUNC_(array(10,20));
       0	10
       1	20
      > SELECT * FROM _FUNC_(collection => array(10,20));
       0	10
       1	20
  """,
  since = "3.5.0",
  group = "generator_funcs")
// scalastyle:on line.size.limit line.contains.tab
object PosExplodeGeneratorBuilder extends PosExplodeGeneratorBuilderBase {
  override def isOuter: Boolean = false
}

// scalastyle:off line.size.limit line.contains.tab
@ExpressionDescription(
  usage = "_FUNC_(expr) - Separates the elements of array `expr` into multiple rows with positions, or the elements of map `expr` into multiple rows and columns with positions. Unless specified otherwise, uses the column name `pos` for position, `col` for elements of the array or `key` and `value` for elements of the map.",
  examples = """
    Examples:
      > SELECT * FROM _FUNC_(array(10,20));
       0	10
       1	20
      > SELECT * FROM _FUNC_(collection => array(10,20));
       0	10
       1	20
  """,
  since = "3.5.0",
  group = "generator_funcs")
// scalastyle:on line.size.limit line.contains.tab
object PosExplodeOuterGeneratorBuilder extends PosExplodeGeneratorBuilderBase {
  override def isOuter: Boolean = true
}

/**
 * Explodes an array of structs into a table.
 */
case class Inline(child: Expression) extends UnaryExpression with CollectionGenerator {
  override val inline: Boolean = true
  override val position: Boolean = false

  override def checkInputDataTypes(): TypeCheckResult = child.dataType match {
    case ArrayType(st: StructType, _) =>
      TypeCheckResult.TypeCheckSuccess
    case _ =>
      DataTypeMismatch(
        errorSubClass = "UNEXPECTED_INPUT_TYPE",
        messageParameters = Map(
          "paramIndex" -> ordinalNumber(0),
          "requiredType" -> toSQLType("ARRAY<STRUCT>"),
          "inputSql" -> toSQLExpr(child),
          "inputType" -> toSQLType(child.dataType))
      )
  }

  override def elementSchema: StructType = child.dataType match {
    case ArrayType(st: StructType, false) => st
    case ArrayType(st: StructType, true) => st.asNullable
  }

  override def collectionType: DataType = child.dataType

  private lazy val numFields = elementSchema.fields.length

  private lazy val generatorNullRow = new GenericInternalRow(elementSchema.length)

  override def eval(input: InternalRow): IterableOnce[InternalRow] = {
    val inputArray = child.eval(input).asInstanceOf[ArrayData]
    if (inputArray == null) {
      Nil
    } else {
      for (i <- 0 until inputArray.numElements()) yield {
        val s = inputArray.getStruct(i, numFields)
        if (s == null) generatorNullRow else s
      }
    }
  }

  override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    child.genCode(ctx)
  }

  override protected def withNewChildInternal(newChild: Expression): Inline = copy(child = newChild)
}

trait InlineGeneratorBuilderBase extends GeneratorBuilder {
  override def functionSignature: Option[FunctionSignature] =
    Some(FunctionSignature(Seq(InputParameter("input"))))
  override def buildGenerator(funcName: String, expressions: Seq[Expression]): Generator = {
    assert(expressions.size == 1)
    Inline(expressions(0))
  }
}

// scalastyle:off line.size.limit line.contains.tab
@ExpressionDescription(
  usage = "_FUNC_(expr) - Explodes an array of structs into a table. Uses column names col1, col2, etc. by default unless specified otherwise.",
  arguments = """
    Arguments:
      * expr - An array-of-structs expression whose struct fields become the
          columns of each generated row.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(array(struct(1, 'a'), struct(2, 'b')));
       1	a
       2	b
      > SELECT _FUNC_(input => array(struct(1, 'a'), struct(2, 'b')));
       1	a
       2	b
  """,
  since = "2.0.0",
  group = "generator_funcs")
// scalastyle:on line.size.limit line.contains.tab
object InlineExpressionBuilder extends ExpressionBuilder {
  override def functionSignature: Option[FunctionSignature] =
    Some(FunctionSignature(Seq(InputParameter("input"))))

  override def build(funcName: String, expressions: Seq[Expression]) : Expression =
    Inline(expressions(0))
}

// scalastyle:off line.size.limit line.contains.tab
@ExpressionDescription(
  usage = "_FUNC_(expr) - Explodes an array of structs into a table. Uses column names col1, col2, etc. by default unless specified otherwise.",
  examples = """
    Examples:
      > SELECT * FROM _FUNC_(array(struct(1, 'a'), struct(2, 'b')));
       1	a
       2	b
      > SELECT * FROM _FUNC_(input => array(struct(1, 'a'), struct(2, 'b')));
       1	a
       2	b
  """,
  since = "3.4.0",
  group = "generator_funcs")
// scalastyle:on line.size.limit line.contains.tab
object InlineGeneratorBuilder extends InlineGeneratorBuilderBase {
  override def isOuter: Boolean = false
}

// scalastyle:off line.size.limit line.contains.tab
@ExpressionDescription(
  usage = "_FUNC_(expr) - Explodes an array of structs into a table. Uses column names col1, col2, etc. by default unless specified otherwise.",
  examples = """
    Examples:
      > SELECT * FROM _FUNC_(array(struct(1, 'a'), struct(2, 'b')));
       1	a
       2	b
      > SELECT * FROM _FUNC_(input => array(struct(1, 'a'), struct(2, 'b')));
       1	a
       2	b
  """,
  since = "3.4.0",
  group = "generator_funcs")
// scalastyle:on line.size.limit line.contains.tab
object InlineOuterGeneratorBuilder extends InlineGeneratorBuilderBase {
  override def isOuter: Boolean = true
}

/**
 * Expands one or more arrays into a table, one row per element, implementing the ANSI SQL
 * `UNNEST` collection derived table used in the FROM clause.
 *
 * When several arrays are supplied they are expanded in parallel: the number of output rows is
 * the length of the longest array, and shorter arrays are padded with NULLs. A NULL array is
 * treated as an empty array (contributes no elements). This matches the multi-array semantics of
 * PostgreSQL and Trino.
 *
 * Each array contributes exactly one output column holding its element as-is; unlike `inline`,
 * arrays of structs are not expanded into one column per field. When `withOrdinality` is set, a
 * trailing 1-based `BIGINT` ordinality column is appended, matching `WITH ORDINALITY` in
 * PostgreSQL and Trino (BigQuery's 0-based `WITH OFFSET` is intentionally not adopted).
 *
 * {{{
 *   SELECT * FROM UNNEST(array(10, 20), array(30)) WITH ORDINALITY ->
 *   10   30     1
 *   20   NULL   2
 * }}}
 *
 * Under whole-stage codegen, `GenerateExec` generates the loop over the arrays itself (see
 * `GenerateExec.codeGenUnnest`): the per-array zip with NULL padding and the ordinality do not
 * map onto the [[CollectionGenerator]] code path, which reads a single `ArrayData`/`MapData`.
 * Both that loop and [[eval]], the interpreted path, build the rows lazily.
 */
case class Unnest(children: Seq[Expression], withOrdinality: Boolean)
  extends Generator {

  private lazy val arrayElementTypes: Seq[ArrayType] =
    children.map(_.dataType.asInstanceOf[ArrayType])

  override def checkInputDataTypes(): TypeCheckResult = {
    if (children.isEmpty) {
      throw QueryCompilationErrors.wrongNumArgsError(
        toSQLId(prettyName), Seq("> 0"), children.length)
    }
    val nonArray = children.zipWithIndex.collectFirst {
      case (e, idx) if !e.dataType.isInstanceOf[ArrayType] => (e, idx)
    }
    nonArray match {
      case Some((e, idx)) =>
        DataTypeMismatch(
          errorSubClass = "UNEXPECTED_INPUT_TYPE",
          messageParameters = Map(
            "paramIndex" -> ordinalNumber(idx),
            "requiredType" -> toSQLType(ArrayType),
            "inputSql" -> toSQLExpr(e),
            "inputType" -> toSQLType(e.dataType)))
      case None =>
        TypeCheckResult.TypeCheckSuccess
    }
  }

  override def elementSchema: StructType = {
    // With a single array keep the `explode`-compatible default name `col`; with several arrays
    // use positional names `col0`, `col1`, and so on. A shorter array yields NULLs in the
    // padded rows, so a padded column is always nullable regardless of the array's own
    // `containsNull`.
    val padded = children.length > 1
    val arrayFields = arrayElementTypes.zipWithIndex.map { case (at, idx) =>
      val name = if (children.length == 1) "col" else s"col$idx"
      StructField(name, at.elementType, nullable = at.containsNull || padded)
    }
    val fields = if (withOrdinality) {
      arrayFields :+ StructField("ordinality", LongType, nullable = false)
    } else {
      arrayFields
    }
    StructType(fields)
  }

  override def eval(input: InternalRow): IterableOnce[InternalRow] = {
    val arrays = children.map(_.eval(input).asInstanceOf[ArrayData])
    // The number of output rows is the length of the longest array; a null array counts as empty.
    val numRows = arrays.iterator
      .map(a => if (a == null) 0 else a.numElements())
      .foldLeft(0)(math.max)
    val numArrays = arrays.length
    val numFields = if (withOrdinality) numArrays + 1 else numArrays
    // Build each output row lazily so that neither a single wide array nor a correlated LATERAL
    // UNNEST over many input rows materializes the whole expansion up front; the interpreted
    // GenerateExec pulls rows one at a time (whole-stage codegen does not call this). The iterator
    // is single-pass but only ever traversed once per input row (GenerateExec's `outer` emptiness
    // check uses `hasNext`, which does not build a row).
    (0 until numRows).iterator.map { row =>
      val fields = new Array[Any](numFields)
      var col = 0
      while (col < numArrays) {
        val arr = arrays(col)
        fields(col) = if (arr != null && row < arr.numElements() && !arr.isNullAt(row)) {
          arr.get(row, arrayElementTypes(col).elementType)
        } else {
          null
        }
        col += 1
      }
      if (withOrdinality) {
        // Widen before incrementing so the 1-based ordinality cannot overflow Int near the top of
        // the range (the ordinality column is BIGINT).
        fields(numArrays) = row.toLong + 1L
      }
      // Wrap the array by reference (no copy) rather than InternalRow.fromSeq, which re-copies.
      new GenericInternalRow(fields)
    }
  }

  // `GenerateExec` generates the code of UNNEST itself and does not call this; UNNEST can only
  // appear as the generator of a `Generate`.
  override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode =
    throw QueryExecutionErrors.cannotGenerateCodeForExpressionError(this)

  override def prettyName: String = "unnest"

  // Keep the `withOrdinality` flag out of the default `toString`/EXPLAIN rendering (where it would
  // otherwise appear as a bare `true` argument) and instead surface it as a readable suffix.
  override def stringArgs: Iterator[Any] = {
    val childArgs = children.iterator
    if (withOrdinality) childArgs ++ Iterator("WITH ORDINALITY") else childArgs
  }

  override protected def withNewChildrenInternal(
      newChildren: IndexedSeq[Expression]): Unnest = copy(children = newChildren)
}

@ExpressionDescription(
  usage = """_FUNC_() - Get Spark SQL keywords""",
  examples = """
    Examples:
      > SELECT * FROM _FUNC_() LIMIT 2;
       ADD  false
       AFTER  false
  """,
  since = "3.5.0",
  group = "generator_funcs")
case class SQLKeywords() extends LeafExpression with Generator with CodegenFallback {
  override def elementSchema: StructType = new StructType()
    .add("keyword", StringType, nullable = false)
    .add("reserved", BooleanType, nullable = false)

  override def eval(input: InternalRow): IterableOnce[InternalRow] = {
    val reservedList = getReservedList()
    keywords.zip(reservedList).map { case (keyword, isReserved) =>
      InternalRow(UTF8String.fromString(keyword), isReserved)
    }
  }

  override def prettyName: String = "sql_keywords"
}

@ExpressionDescription(
  usage = """_FUNC_() - Get all of the Spark SQL string collations""",
  examples = """
    Examples:
      > SELECT * FROM _FUNC_() WHERE NAME = 'UTF8_BINARY';
       SYSTEM  BUILTIN  UTF8_BINARY NULL  NULL  ACCENT_SENSITIVE  CASE_SENSITIVE  NO_PAD  NULL
  """,
  since = "4.0.0",
  group = "generator_funcs")
case class Collations() extends LeafExpression with Generator with CodegenFallback {
  override def elementSchema: StructType = new StructType()
    .add("CATALOG", StringType, nullable = false)
    .add("SCHEMA", StringType, nullable = false)
    .add("NAME", StringType, nullable = false)
    .add("LANGUAGE", StringType)
    .add("COUNTRY", StringType)
    .add("ACCENT_SENSITIVITY", StringType, nullable = false)
    .add("CASE_SENSITIVITY", StringType, nullable = false)
    .add("PAD_ATTRIBUTE", StringType, nullable = false)
    .add("ICU_VERSION", StringType)

  override def eval(input: InternalRow): IterableOnce[InternalRow] = {
    CollationFactory.listCollations().asScala.map(CollationFactory.loadCollationMeta).map { m =>
      InternalRow(
        UTF8String.fromString(m.catalog),
        UTF8String.fromString(m.schema),
        UTF8String.fromString(m.collationName),
        UTF8String.fromString(m.language),
        UTF8String.fromString(m.country),
        UTF8String.fromString(
          if (m.accentSensitivity) "ACCENT_SENSITIVE" else "ACCENT_INSENSITIVE"),
        UTF8String.fromString(
          if (m.caseSensitivity) "CASE_SENSITIVE" else "CASE_INSENSITIVE"),
        UTF8String.fromString(m.padAttribute),
        UTF8String.fromString(m.icuVersion))
    }
  }

  override def prettyName: String = "collations"
}
