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

import org.apache.spark.{QueryContext, SparkException, TaskContext}
import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.{CatalystTypeConverters, InternalRow}
import org.apache.spark.sql.catalyst.analysis.{ExpressionBuilder, GeneratorBuilder, MultiAlias}
import org.apache.spark.sql.catalyst.analysis.TypeCheckResult
import org.apache.spark.sql.catalyst.analysis.TypeCheckResult.DataTypeMismatch
import org.apache.spark.sql.catalyst.expressions.Cast._
import org.apache.spark.sql.catalyst.expressions.GapFillNeighbors.{FIRST_FIELD, LAST_TIME_OFFSET, NEXT_OFFSET, NEXT_TIME_FIELD, NEXT_TIME_OFFSET}
import org.apache.spark.sql.catalyst.expressions.GapFillRows.{valueField, TIME_FIELD}
import org.apache.spark.sql.catalyst.expressions.GapFillRowsIterator.{AFTER_ROWS, INPUT_ROW_DONE, INPUT_ROW_NEXT, KILL_CHECK_INTERVAL, LEADING_ROWS}
import org.apache.spark.sql.catalyst.expressions.codegen._
import org.apache.spark.sql.catalyst.expressions.codegen.Block._
import org.apache.spark.sql.catalyst.plans.logical.{FunctionSignature, GapFillMethod, InputParameter}
import org.apache.spark.sql.catalyst.trees.TreePattern.{GAP_FILL_ROWS, GENERATOR, TreePattern}
import org.apache.spark.sql.catalyst.util.{truncatedString, ArrayData, CollationFactory, DateFormatter, DateTimeUtils, GapFillBins, IntervalStringStyles, IntervalUtils, LinearInterpolation, MapData, TimestampFormatter}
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
 * Its children are, in this order, `neighbors`, the time column, the value columns (each input
 * column other than the partition and time columns, once), the clause values from `binWidth` to
 * `maxGap`, and the CONSTANT values of `fillMethods`, which has one method per value column. When
 * the input sets the time or a value column to a constant, FoldablePropagation can replace that
 * column here with the constant, so these children are not always attributes. Each row it makes
 * has the time column, the value columns, and then BIN_START and IS_GENERATED when they are asked
 * for. The clause values and the CONSTANT values are literals once the Finish Analysis batch of
 * the optimizer has run. `alignTo`, `rangeStart` and `rangeEnd` have the type of the time column.
 * `timeZoneId` is the session time zone for a TIMESTAMP time column, so that bins of a day or more
 * get the same grid as TIME_BUCKET.
 *
 * It makes the rows added before the input row when that row is the first row of its series that
 * has a time, then the input row, then the rows added after it, see [[GapFillBins]]. So when the
 * input rows come in the order of the window, the rows it makes of a series come in time order.
 *
 * The interpreted path and the generated code use the same [[GapFillRowsIterator]]. The generated
 * code only evaluates the children on the input row and hands their values to the iterator.
 *
 * It raises two errors, both with the GAP FILL clause as their query context. It raises
 * GAP_FILL_TOO_MANY_ROWS when one input row would add more than [[GapFillBins.MAX_ADDED_ROWS]]
 * rows, before any added row is made. It raises GAP_FILL_DATETIME_OVERFLOW when the bin of a time
 * cannot be computed in a long, as in TIME_BUCKET: when the time is further from ALIGN TO than a
 * long can hold, or when the bin number times the width or the bin start does not fit in a long.
 * It also raises it when a bin start that it outputs is outside the years 1 to 9999.
 *
 * What happens when the start of the next bin does not fit in a long depends on the bins. With
 * TIMESTAMP or TIMESTAMP_NTZ bins of a day or more, the search for the bin of a time also computes
 * the start of the next bin, as the search of TIME_BUCKET does. So it raises
 * GAP_FILL_DATETIME_OVERFLOW when that start does not fit in a long. This is true on a grid whose
 * bins are not exact time apart, as in a session time zone whose offset changes. It is also true
 * on an exact grid of such bins, for example 1 DAY bins in UTC, where that start is ALIGN TO plus
 * the next bin number times the width. With bins under a day, a next bin start that does not fit
 * in a long raises no error. The check of the added rows then finds no bin start after the time,
 * so no row is added after it. This can only happen for a time after the year 9999. A DATE bin
 * start always fits in a long.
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
    timeZoneId: Option[String]) extends Generator with SupportQueryContext {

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

  // The analyzer makes this generator with the origin of the GAP FILL clause.
  override def initQueryContext(): Option[QueryContext] = Some(origin.context)

  /** Returns a new iterator, which makes the rows of every input row of one task. */
  def newIterator(): GapFillRowsIterator = new GapFillRowsIterator(this)

  @transient private lazy val rows = newIterator()

  override def eval(input: InternalRow): IterableOnce[InternalRow] = rows.start(input)

  override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val generator = ctx.addReferenceObj("gapFillRows", this)
    val iterator = ctx.addMutableState(classOf[GapFillRowsIterator].getName,
      "gapFillRowsIterator", v => s"$v = $generator.newIterator();", forceInline = true)
    val row = ctx.freshName("gapFillRow")
    val time = timeColumn.genCode(ctx)
    // The values go into the row as they are, as in eval. They are not copied, so a string can
    // point into the input row, which stays valid while its rows are made.
    val values = valueColumns.zipWithIndex.map { case (column, i) =>
      val value = column.genCode(ctx)
      val set = if (CodeGenerator.isPrimitiveType(column.dataType)) {
        CodeGenerator.setColumn(row, column.dataType, valueField(i), value.value)
      } else {
        s"$row.update(${valueField(i)}, ${value.value})"
      }
      s"""
         |${value.code}
         |if (${value.isNull}) {
         |  $row.setNullAt(${valueField(i)});
         |} else {
         |  $set;
         |}
       """.stripMargin
    }
    val neighborsRow = neighbors.genCode(ctx)
    val code =
      code"""
         |${time.code}
         |InternalRow $row = $iterator.row();
         |${values.mkString("\n")}
         |${neighborsRow.code}
         |scala.collection.Iterator ${ev.value} = $iterator.start(${time.isNull}, ${time.value},
         |  ${neighborsRow.isNull} ? null : ${neighborsRow.value});
       """.stripMargin
    ev.copy(code = code, isNull = FalseLiteral)
  }

  override def toString: String = (s"neighbors=$neighbors" +: GapFillRows.clauseArgs(
    timeColumn, valueColumns, fillMethods, binWidth, alignTo, rangeStart, rangeEnd, maxGap,
    timeZoneId)).mkString(s"$prettyName(", ", ", ")")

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

object GapFillRows {
  /** The field of the time column in a row that [[GapFillRows]] makes. */
  val TIME_FIELD: Int = 0

  /**
   * Returns the field of value column `column` in a row that [[GapFillRows]] makes. The value
   * columns come right after the time column, and BIN_START and IS_GENERATED come after the value
   * columns.
   */
  def valueField(column: Int): Int = column + 1

  /**
   * Returns the arguments of a GAP FILL clause in a readable form for EXPLAIN, with the times in
   * `timeZoneId`, or in UTC without it, which is the time zone of the grid of every time that GAP
   * FILL takes. It raises no error, also for a time zone that does not match the time type, which
   * the grid rejects when the query runs.
   */
  def clauseArgs(
      timeColumn: Expression,
      valueColumns: Seq[Expression],
      fillMethods: Seq[GapFillMethod],
      binWidth: Expression,
      alignTo: Expression,
      rangeStart: Option[Expression],
      rangeEnd: Option[Expression],
      maxGap: Option[Expression],
      timeZoneId: Option[String]): Seq[String] = {
    val maxFields = SQLConf.get.maxToStringFields
    def interval(micros: Long): String = IntervalUtils.toDayTimeIntervalString(
      micros, IntervalStringStyles.ANSI_STYLE, DayTimeIntervalType.DAY, DayTimeIntervalType.SECOND)
    // As in the EXPLAIN text of BIN BY, the text of every plan is built when its query starts.
    val zone = DateTimeUtils.getZoneId(timeZoneId.getOrElse("UTC"))
    val formatTime: Any => String = if (timeColumn.dataType == DateType) {
      val formatter = DateFormatter()
      days => formatter.format(days.asInstanceOf[Int])
    } else {
      val formatter = TimestampFormatter.getFractionFormatter(zone)
      micros => formatter.format(micros.asInstanceOf[Long])
    }
    def value(expression: Expression, show: Any => String): String = expression match {
      case Literal(literal, _) if literal != null => show(literal)
      case _ => expression.toString
    }
    def time(expression: Expression): String = value(expression, formatTime)
    def length(expression: Expression): String =
      value(expression, micros => interval(micros.asInstanceOf[Long]))
    val fills = valueColumns.zip(fillMethods).flatMap {
      case (column, GapFillMethod.Linear) => Some(s"$column LINEAR")
      case (column, GapFillMethod.ForwardFill) => Some(s"$column FFILL")
      case (column, GapFillMethod.BackwardFill) => Some(s"$column BFILL")
      case (column, GapFillMethod.Constant(constant)) => Some(s"$column CONSTANT ${constant.sql}")
      // A NULL column is not shown, because NULL is also the fill of every column that FILL does
      // not name.
      case (_, GapFillMethod.Null) => None
    }
    Seq(
      s"orderBy=$timeColumn",
      s"binWidth=${length(binWidth)}",
      s"alignTo=${time(alignTo)}") ++
      (for (start <- rangeStart; end <- rangeEnd) yield s"range=[${time(start)}, ${time(end)})") ++
      maxGap.map(gap => s"maxGap=${length(gap)}") ++
      Option.when(fills.nonEmpty)(s"fill=${truncatedString(fills, "[", ", ", "]", maxFields)}") ++
      timeZoneId.map(zone => s"zone=$zone")
  }
}

/**
 * The rows that [[GapFillRows]] makes from one input row at a time. `start` reads the input
 * row. The input row is always [[row]], and every added row is one other row object, so a row
 * must be used before the next. The generated code of [[GapFillRows]] puts the values of the
 * input row in [[row]] itself and then calls `start` with the time and `neighbors`.
 */
class GapFillRowsIterator(generator: GapFillRows) extends Iterator[InternalRow] {
  private val bins = GapFillBins(generator.timeColumn.dataType, generator.binWidth,
    generator.alignTo, generator.rangeStart, generator.rangeEnd, generator.maxGap,
    generator.timeZoneId, generator.getContextOrNull())
  private val numValues = generator.valueColumns.length
  private val methods = generator.fillMethods.toArray
  private val values = generator.valueColumns.toArray
  private val constants: Array[Any] = methods.map {
    case GapFillMethod.Constant(value) => value.eval()
    case GapFillMethod.Null | GapFillMethod.ForwardFill | GapFillMethod.BackwardFill |
        GapFillMethod.Linear => null
  }
  // The first struct field of `neighbors` of each column.
  private val fields: Array[Int] = GapFillNeighbors.firstValueFields(generator.fillMethods)
  private val fieldTypes = {
    // The fields of each column come from the methods of this generator alone, so `neighbors`
    // must be the struct of its FFILL, BFILL and LINEAR columns, in the order of its value
    // columns. This checks it once per iterator. Two such columns with the same method and type
    // cannot be told apart.
    val withFields = generator.valueColumns.zip(generator.fillMethods).filter {
      case (_, method) => GapFillNeighbors.hasValueFields(method)
    }
    val expected = GapFillNeighbors.structType(generator.timeColumn.dataType,
      withFields.map(_._1.dataType), withFields.map(_._2))
    val neighborsType = generator.neighbors.dataType
    if (!DataType.equalsIgnoreNullability(neighborsType, expected)) {
      throw SparkException.internalError(s"The GAP FILL generator needs a struct of type " +
        s"${expected.sql}, but its window function gives ${neighborsType.sql}.")
    }
    neighborsType.asInstanceOf[StructType].fields.map(_.dataType)
  }
  // A DATE time is a number of days.
  private val timeIsDate = bins.isDate
  private val binStartIndex = valueField(numValues)
  private val isGeneratedIndex =
    if (generator.outputBinStart) binStartIndex + 1 else binStartIndex
  /** The input row. */
  val row = new GenericInternalRow(generator.elementSchema.length)
  // Every added row is this one row object. The added rows before the input row come first, so
  // they cannot use [[row]], which holds the values of the input row until it is returned.
  private val added = new GenericInternalRow(generator.elementSchema.length)

  private var neighborsRow: InternalRow = _
  // Goes through the bin starts of the added rows of the current input row, first those before
  // it, then `afterRows`, which checkAddedRows returns with them before any added row is made.
  private val cursor = bins.newCursor()
  private var afterRows = GapFillBins.Run(0L, 0L, 0L)
  // The first `numInterpolated` entries are the LINEAR columns with a value on both sides of the
  // rows after the input row, with those two values and their times, read once per input row.
  private val interpolatedColumns = new Array[Int](numValues)
  private val lastValues = new Array[Any](numValues)
  private val lastTimes = new Array[Long](numValues)
  private val nextValues = new Array[Any](numValues)
  private val nextTimes = new Array[Long](numValues)
  private var numInterpolated = 0
  // The stage of the rows of the current input row, one of the stages of the companion object.
  private var stage = LEADING_ROWS
  private var timeIsNull = false
  // A long gap adds rows for a long time from one input row, so the iterator checks for a task
  // kill every KILL_CHECK_INTERVAL added rows, across input rows, as BIN BY does.
  private var addedSinceKillCheck = 0

  def start(input: InternalRow): this.type = {
    val rawTime = generator.timeColumn.eval(input)
    var i = 0
    while (i < numValues) {
      row.update(valueField(i), values(i).eval(input))
      i += 1
    }
    if (rawTime == null) {
      start(true, 0L, null)
    } else {
      val inputTime =
        if (timeIsDate) rawTime.asInstanceOf[Int].toLong else rawTime.asInstanceOf[Long]
      start(false, inputTime, generator.neighbors.eval(input).asInstanceOf[InternalRow])
    }
  }

  /**
   * Starts the rows of an input row whose values are already in [[row]]. `inputNeighbors` is read
   * only when the time is not NULL.
   */
  def start(timeIsNull: Boolean, time: Long, inputNeighbors: InternalRow): this.type = {
    this.timeIsNull = timeIsNull
    cursor.reset(GapFillBins.Run(0L, 0L, 0L))
    stage = INPUT_ROW_NEXT
    if (timeIsNull) {
      row.setNullAt(TIME_FIELD)
      if (generator.outputBinStart) row.setNullAt(binStartIndex)
    } else {
      setTime(row, TIME_FIELD, time)
      // The bin of every time is computed, so a time whose bin cannot be computed in a long, such
      // as one further from ALIGN TO than a long can hold or one whose bin number times the width
      // does not fit, raises GAP_FILL_DATETIME_OVERFLOW, also when no bin start is output.
      // TIME_BUCKET fails on such a time too.
      val timeBin = bins.binAndNextOf(time)
      if (generator.outputBinStart) {
        setTime(row, binStartIndex, bins.checkBinStartYear(timeBin._2))
      }
      neighborsRow = inputNeighbors
      // The added rows are checked before any of them is written, so a row that would add too
      // many rows fails at once.
      val next = timeAt(NEXT_TIME_FIELD)
      val first = neighborsRow.getBoolean(FIRST_FIELD)
      val (leadingRows, after) =
        bins.checkAddedRows(time, timeBin, first, next, neighborsRow.isNullAt(NEXT_TIME_FIELD))
      afterRows = after
      if (first) {
        cursor.reset(leadingRows)
        if (cursor.hasNext) setAddedValues(afterInput = false)
        stage = LEADING_ROWS
      }
    }
    if (generator.outputIsGenerated) row.setBoolean(isGeneratedIndex, false)
    this
  }

  override def hasNext: Boolean = {
    if (stage == LEADING_ROWS && !cursor.hasNext) {
      stage = INPUT_ROW_NEXT
    }
    if (stage == INPUT_ROW_DONE) {
      stage = AFTER_ROWS
      if (!timeIsNull) {
        cursor.reset(afterRows)
        if (cursor.hasNext) setAddedValues(afterInput = true)
      }
    }
    stage == INPUT_ROW_NEXT || cursor.hasNext
  }

  override def next(): InternalRow = {
    if (!hasNext) {
      throw new NoSuchElementException("No GAP FILL row is left")
    }
    if (stage == INPUT_ROW_NEXT) {
      stage = INPUT_ROW_DONE
      row
    } else {
      addedSinceKillCheck += 1
      if (addedSinceKillCheck == KILL_CHECK_INTERVAL) {
        addedSinceKillCheck = 0
        val context = TaskContext.get()
        if (context != null) context.killTaskIfInterrupted()
      }
      // checkAddedRows checked that every bin start of the run is between the years 1 and 9999.
      val binStart = cursor.next()
      setTime(added, TIME_FIELD, binStart)
      if (generator.outputBinStart) setTime(added, binStartIndex, binStart)
      // Only the rows after the input row have LINEAR values. For the rows before it,
      // setAddedValues sets numInterpolated to 0.
      var k = 0
      while (k < numInterpolated) {
        val i = interpolatedColumns(k)
        added.update(valueField(i), LinearInterpolation.interpolate(values(i).dataType,
          lastValues(k), lastTimes(k), nextValues(k), nextTimes(k), binStart))
        k += 1
      }
      added
    }
  }

  // Sets field `field` of `target` to `time`, which is a number of days for a DATE time.
  private def setTime(target: InternalRow, field: Int, time: Long): Unit =
    if (timeIsDate) target.setInt(field, time.toInt) else target.setLong(field, time)

  // Returns the time in field `field` of `neighbors`, which is a number of days for a DATE time.
  private def timeAt(field: Int): Long =
    if (timeIsDate) neighborsRow.getInt(field).toLong else neighborsRow.getLong(field)

  /**
   * Sets the values that are the same in every added row on one side of the input row. It is
   * called only when that side adds a row. A row before the input row has no FFILL or LINEAR
   * value, and its BFILL value can be that of the input row, which [[row]] holds.
   */
  private def setAddedValues(afterInput: Boolean): Unit = {
    numInterpolated = 0
    var i = 0
    while (i < numValues) {
      methods(i) match {
        case GapFillMethod.ForwardFill if afterInput =>
          added.update(valueField(i), neighborsRow.get(fields(i), fieldTypes(fields(i))))
        case GapFillMethod.BackwardFill =>
          val value = if (afterInput) null else row.get(valueField(i), values(i).dataType)
          val next = neighborsRow.get(fields(i), fieldTypes(fields(i)))
          added.update(valueField(i), if (value != null) value else next)
        case GapFillMethod.Linear if afterInput =>
          // The row of each bin computes its own value from the two values around the gap.
          val field = fields(i)
          if (!neighborsRow.isNullAt(field) && !neighborsRow.isNullAt(field + NEXT_OFFSET)) {
            interpolatedColumns(numInterpolated) = i
            lastValues(numInterpolated) = neighborsRow.get(field, fieldTypes(field))
            lastTimes(numInterpolated) = timeAt(field + LAST_TIME_OFFSET)
            nextValues(numInterpolated) =
              neighborsRow.get(field + NEXT_OFFSET, fieldTypes(field + NEXT_OFFSET))
            nextTimes(numInterpolated) = timeAt(field + NEXT_TIME_OFFSET)
            numInterpolated += 1
          }
          added.setNullAt(valueField(i))
        case GapFillMethod.ForwardFill | GapFillMethod.Linear | GapFillMethod.Null =>
          added.setNullAt(valueField(i))
        case _: GapFillMethod.Constant => added.update(valueField(i), constants(i))
      }
      i += 1
    }
    if (generator.outputIsGenerated) added.setBoolean(isGeneratedIndex, true)
  }
}

object GapFillRowsIterator {
  // The stages of the rows of one input row, in the order in which they come.

  /** The rows added before the input row are being made. */
  private val LEADING_ROWS = 0

  /** The input row comes next. */
  private val INPUT_ROW_NEXT = 1

  /** The input row is returned, and the rows added after it are not set yet. */
  private val INPUT_ROW_DONE = 2

  /** The rows added after the input row are being made. */
  private val AFTER_ROWS = 3

  /** The number of added rows between two checks for a task kill. */
  private val KILL_CHECK_INTERVAL = 1024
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
    case ArrayType(StructLike(_), _) =>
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
    case ArrayType(StructLike(fields), containsNull) =>
      val schema = StructType(fields)
      if (containsNull) schema.asNullable else schema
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
