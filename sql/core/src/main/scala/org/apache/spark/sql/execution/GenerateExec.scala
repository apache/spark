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

import org.apache.spark.rdd.RDD
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.codegen._
import org.apache.spark.sql.catalyst.expressions.codegen.Block._
import org.apache.spark.sql.catalyst.plans.physical.Partitioning
import org.apache.spark.sql.execution.metric.SQLMetrics
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._
import org.apache.spark.util.ArrayImplicits._

/**
 * For lazy computing, be sure the generator.terminate() called in the very last
 * TODO reusing the CompletionIterator?
 */
private[execution] sealed case class LazyIterator(func: () => IterableOnce[InternalRow])
  extends Iterator[InternalRow] {

  lazy val results: Iterator[InternalRow] = func().iterator
  override def hasNext: Boolean = results.hasNext
  override def next(): InternalRow = results.next()
}

/**
 * Applies a [[Generator]] to a stream of input rows, combining the
 * output of each into a new stream of rows.  This operation is similar to a `flatMap` in functional
 * programming with one important additional feature, which allows the input rows to be joined with
 * their output.
 *
 * This operator supports whole stage code generation for generators that do not implement
 * terminate().
 *
 * @param generator the generator expression
 * @param requiredChildOutput required attributes from child's output
 * @param outer when true, each input row will be output at least once, even if the output of the
 *              given `generator` is empty.
 * @param generatorOutput the qualified output attributes of the generator of this node, which
 *                        constructed in analysis phase, and we can not change it, as the
 *                        parent node bound with it already.
 */
case class GenerateExec(
    generator: Generator,
    requiredChildOutput: Seq[Attribute],
    outer: Boolean,
    generatorOutput: Seq[Attribute],
    child: SparkPlan)
  extends UnaryExecNode with CodegenSupport {

  override def output: Seq[Attribute] = requiredChildOutput ++ generatorOutput

  override lazy val metrics = Map(
    "numOutputRows" -> SQLMetrics.createMetric(sparkContext, "number of output rows"))

  override def producedAttributes: AttributeSet = AttributeSet(generatorOutput)

  override def outputPartitioning: Partitioning = child.outputPartitioning

  lazy val boundGenerator: Generator = BindReferences.bindReference(generator, child.output)

  protected override def doExecute(): RDD[InternalRow] = {
    // The terminate() of the generator should be triggered after all of the rows in the partition
    val numOutputRows = longMetric("numOutputRows")
    child.execute().mapPartitionsWithIndexInternal { (index, iter) =>
      // A task can compute a partition more than once, for example for a cartesian product of an
      // RDD with itself, so each computation gets its own copy of a generator with state.
      val partitionGenerator =
        boundGenerator.freshCopyIfContainsStatefulExpression().asInstanceOf[Generator]
      partitionGenerator.foreach {
        case n: Nondeterministic => n.initialize(index)
        case _ =>
      }
      val generatorNullRow = new GenericInternalRow(generator.elementSchema.length)
      val rows = if (requiredChildOutput.nonEmpty) {

        val pruneChildForResult: InternalRow => InternalRow = {
          // The declared output of this operator is `requiredChildOutput ++ generatorOutput`.
          // If `child.output` is different from `requiredChildOutput`, we must do an projection
          // to adjust the child output and make sure the final result matches the declared output.
          if (child.output == requiredChildOutput) {
            identity
          } else {
            UnsafeProjection.create(requiredChildOutput, child.output)
          }
        }

        val joinedRow = new JoinedRow
        iter.flatMap { row =>
          // we should always set the left (required child output)
          joinedRow.withLeft(pruneChildForResult(row))
          val outputRows = partitionGenerator.eval(row)
          if (outer && outputRows.iterator.isEmpty) {
            joinedRow.withRight(generatorNullRow) :: Nil
          } else {
            outputRows.iterator.map(joinedRow.withRight)
          }
        } ++ LazyIterator(() => partitionGenerator.terminate()).map { row =>
          // we leave the left side as the last element of its child output
          // keep it the same as Hive does
          joinedRow.withRight(row)
        }
      } else {
        iter.flatMap { row =>
          val outputRows = partitionGenerator.eval(row)
          if (outer && outputRows.iterator.isEmpty) {
            Seq(generatorNullRow)
          } else {
            outputRows
          }
        } ++ LazyIterator(() => partitionGenerator.terminate())
      }

      // Convert the rows to unsafe rows.
      val proj = UnsafeProjection.create(output, output)
      proj.initialize(index)
      rows.map { r =>
        numOutputRows += 1
        proj(r)
      }
    }
  }

  override def supportCodegen: Boolean = generator match {
    case _: Unnest => conf.getConf(SQLConf.ENABLE_UNNEST_CODEGEN)
    case g: GapFillRows =>
      conf.getConf(SQLConf.ENABLE_GAP_FILL_CODEGEN) && g.supportCodegen && !outer
    case g => g.supportCodegen
  }

  /**
   * Whether this node starts its generated stage and reads the child rows through an iterator.
   * The loops of UNNEST and of GAP FILL, which may make many rows from one input row, return
   * after any output row and continue on the next call, which loses rows if an operator below it
   * in the same stage holds its loop position in local variables.
   */
  private[execution] def startsCodegenStage: Boolean =
    generator.isInstanceOf[Unnest] || generator.isInstanceOf[GapFillRows]

  override def inputRDDs(): Seq[RDD[InternalRow]] = {
    if (startsCodegenStage) {
      child.execute() :: Nil
    } else {
      child.asInstanceOf[CodegenSupport].inputRDDs()
    }
  }

  protected override def doProduce(ctx: CodegenContext): String = boundGenerator match {
    case u: Unnest => codeGenUnnest(ctx, u)
    case g: GapFillRows => codeGenManyRows(ctx, g)
    case _ => child.asInstanceOf[CodegenSupport].produce(ctx, this)
  }

  // The loop of a Generate that starts its stage returns after each output row that reaches the
  // stage output, so the row needs no copy.
  override def needCopyResult: Boolean = !startsCodegenStage

  // The loop of a Generate that starts its stage reads the stage's input, so it stops at a LIMIT
  // fused above it.
  override protected def canCheckLimitNotReached: Boolean = startsCodegenStage

  override def doConsume(ctx: CodegenContext, input: Seq[ExprCode], row: ExprCode): String = {
    val attrToInputCode = AttributeMap(child.output.zip(input))
    val requiredInput = requiredChildOutput.map(attrToInputCode)
    boundGenerator match {
      case e: CollectionGenerator => codeGenCollection(ctx, e, requiredInput)
      case g => codeGenIterableOnce(ctx, g, requiredInput)
    }
  }

  /**
   * Generate code for [[CollectionGenerator]] expressions.
   */
  private def codeGenCollection(
      ctx: CodegenContext,
      e: CollectionGenerator,
      input: Seq[ExprCode]): String = {

    // Generate code for the generator.
    val data = e.genCode(ctx)

    // Generate looping variables.
    val index = ctx.freshName("index")

    // Add a check if the generate outer flag is true.
    val checks = optionalCode(outer, s"($index == -1)")

    // Add position
    val position = if (e.position) {
      if (outer) {
        Seq(ExprCode(
          JavaCode.isNullExpression(s"$index == -1"),
          JavaCode.variable(index, IntegerType)))
      } else {
        Seq(ExprCode(FalseLiteral, JavaCode.variable(index, IntegerType)))
      }
    } else {
      Seq.empty
    }

    // Generate code for either ArrayData or MapData
    val (initMapData, updateRowData, values) = e.collectionType match {
      case ArrayType(elementType @ StructLike(fields), nullable) if e.inline =>
        val row = codeGenAccessor(ctx, data.value, "col", index, elementType, nullable, checks)
        val fieldChecks = checks ++ optionalCode(nullable, row.isNull)
        val columns = fields.toImmutableArraySeq.zipWithIndex.map { case (f, i) =>
          codeGenAccessor(
            ctx,
            row.value,
            s"st_col${i}",
            i.toString,
            f.dataType,
            f.nullable,
            fieldChecks)
        }
        ("", row.code, columns)

      case ArrayType(dataType, nullable) =>
        ("", "", Seq(codeGenAccessor(ctx, data.value, "col", index, dataType, nullable, checks)))

      case MapType(keyType, valueType, valueContainsNull) =>
        // Materialize the key and the value arrays before we enter the loop.
        val keyArray = ctx.freshName("keyArray")
        val valueArray = ctx.freshName("valueArray")
        val initArrayData =
          s"""
             |ArrayData $keyArray = ${data.isNull} ? null : ${data.value}.keyArray();
             |ArrayData $valueArray = ${data.isNull} ? null : ${data.value}.valueArray();
           """.stripMargin
        val values = Seq(
          codeGenAccessor(ctx, keyArray, "key", index, keyType, nullable = false, checks),
          codeGenAccessor(ctx, valueArray, "value", index, valueType, valueContainsNull, checks))
        (initArrayData, "", values)
    }

    // In case of outer=true we need to make sure the loop is executed at-least once when the
    // array/map contains no input. We do this by setting the looping index to -1 if there is no
    // input, evaluation of the array is prevented by a check in the accessor code.
    val numElements = ctx.freshName("numElements")
    val init = if (outer) {
      s"$numElements == 0 ? -1 : 0"
    } else {
      "0"
    }
    val numOutput = metricTerm(ctx, "numOutputRows")
    s"""
       |${data.code}
       |$initMapData
       |int $numElements = ${data.isNull} ? 0 : ${data.value}.numElements();
       |for (int $index = $init; $index < $numElements; $index++) {
       |  $numOutput.add(1);
       |  $updateRowData
       |  ${consume(ctx, input ++ position ++ values)}
       |}
     """.stripMargin
  }

  /**
   * Generates the loop for [[Unnest]]. The arrays are expanded in parallel: there is one row for
   * each index up to the length of the longest array, an array that is NULL or shorter than that
   * gives NULL, and the optional ordinality is the 1-based index as a BIGINT. See [[Unnest.eval]].
   *
   * The current input row, its arrays and the next index are fields, so the loop can return after
   * any output row and continue on the next call. Like [[Unnest.eval]], it builds the rows lazily:
   * a LIMIT stops it, and rows that leave the stage are not held back.
   */
  private def codeGenUnnest(ctx: CodegenContext, u: Unnest): String = {
    val input = ctx.addMutableState(
      javaType = "scala.collection.Iterator",
      variableName = "input",
      initFunc = v => s"$v = inputs[0];",
      forceInline = true)
    val row = ctx.addMutableState("InternalRow", "unnestRow", forceInline = true)
    val hasMoreRows =
      ctx.addMutableState(CodeGenerator.JAVA_BOOLEAN, "hasMoreRows", forceInline = true)
    val nextIndex = ctx.addMutableState(CodeGenerator.JAVA_INT, "nextIndex", forceInline = true)
    val numRows = ctx.addMutableState(CodeGenerator.JAVA_INT, "numRows", forceInline = true)
    val arrays = u.children.map { c =>
      ctx.addMutableState(CodeGenerator.javaType(c.dataType), "unnestArray", forceInline = true)
    }
    val numElements = u.children.map { _ =>
      ctx.addMutableState(CodeGenerator.JAVA_INT, "numElements", forceInline = true)
    }

    // The arrays are read from a local variable holding the current input row, which the load
    // methods take as a parameter, because a split method may not take a field. The required child
    // columns are read for every output row, after the loop may have returned, so they read the
    // field.
    val loadRow = ctx.freshName("loadRow")
    ctx.INPUT_ROW = loadRow
    ctx.currentVars = null
    // As for explode, these are compiled into the stage: queries that differ only in a primitive
    // literal in them, such as the 5 in sequence(1, id + 5), compile a class each, once per JVM.
    val evaluatedArrays = u.children.map(_.genCode(ctx))
    ctx.INPUT_ROW = row
    val childColumns = BindReferences.bindReferences[Expression](requiredChildOutput, child.output)
      .map(_.genCode(ctx))

    val index = ctx.freshName("index")
    // Add a check if the generate outer flag is true.
    val checks = optionalCode(outer, s"($index == -1)")
    val padded = arrays.length > 1
    val arrayTypes = u.children.map(_.dataType.asInstanceOf[ArrayType])
    val reads = arrays.zip(numElements).zip(arrayTypes).map { case ((array, n), at) =>
      // With a single array, every index is within it, so only several arrays need the check.
      val pastEnd = optionalCode(padded, s"$index >= $n")
      codeGenAccessor(ctx, array, "col", index, at.elementType, at.containsNull, checks ++ pastEnd)
    }
    // Element reads long enough to split, which a wide UNNEST would otherwise push past the 8000
    // bytes HotSpot JIT-compiles, move into methods that store the elements in fields. The values
    // passed to `consume` are still local variables.
    val readsLength = reads.map { r =>
      CodeFormatter.stripExtraNewLinesAndComments(r.code.toString).length
    }.sum
    val (readElements, values) = if (readsLength <= conf.methodSplitThreshold) {
      ("", reads)
    } else {
      val (stores, copies) = reads.zip(arrayTypes).map { case (r, at) =>
        val javaType = CodeGenerator.javaType(at.elementType)
        val valueField = ctx.addMutableState(javaType, "unnestElement", forceInline = true)
        val value = JavaCode.variable(ctx.freshName("col"), at.elementType)
        if (r.isNull == FalseLiteral) {
          (s"${r.code}\n$valueField = ${r.value};",
            ExprCode(code"$javaType $value = $valueField;", FalseLiteral, value))
        } else {
          val isNullField = ctx.addMutableState(
            CodeGenerator.JAVA_BOOLEAN, "unnestElementIsNull", forceInline = true)
          val isNull = JavaCode.isNullVariable(ctx.freshName("isNull"))
          val copy =
            code"""
               |boolean $isNull = $isNullField;
               |$javaType $value = $valueField;
             """.stripMargin
          (s"${r.code}\n$isNullField = ${r.isNull};\n$valueField = ${r.value};",
            ExprCode(copy, isNull, value))
        }
      }.unzip
      (ctx.splitExpressions(stores, funcName = "unnestRead", arguments = Seq("int" -> index)),
        copies)
    }
    // Variables, not expressions of `index`, so that a method a parent operator splits its code
    // into can take them as parameters.
    val ordinality = if (u.withOrdinality) {
      val value = JavaCode.variable(ctx.freshName("ordinality"), LongType)
      if (outer) {
        val isNull = JavaCode.isNullVariable(ctx.freshName("isNull"))
        val code =
          code"""
             |boolean $isNull = $index == -1;
             |long $value = $index + 1L;
           """.stripMargin
        Seq(ExprCode(code, isNull, value))
      } else {
        Seq(ExprCode(code"long $value = $index + 1L;", FalseLiteral, value))
      }
    } else {
      Seq.empty
    }

    // A NULL array has no elements. In case of outer=true the loop is executed once with the index
    // set to -1 when no array has elements, and the accessors then give NULL.
    val loadArrays = evaluatedArrays.zip(arrays).zip(numElements).map { case ((ev, array), n) =>
      s"""
         |${ev.code}
         |$array = ${ev.isNull} ? null : ${ev.value};
         |$n = ${ev.isNull} ? 0 : $array.numElements();
       """.stripMargin
    }
    val initNumRows = s"$numRows = ${numElements.head};\n" +:
      numElements.tail.map(n => s"$numRows = java.lang.Math.max($numRows, $n);\n")
    // Split the per-input-row load out of the loop, which a wide UNNEST would otherwise push past
    // the size HotSpot JIT-compiles.
    val loadInputRow = ctx.splitExpressions(
      loadArrays ++ initNumRows, funcName = "unnestLoad", arguments = Seq("InternalRow" -> loadRow))
    val firstIndex = if (outer) s"$numRows == 0 ? -1 : 0" else "0"
    val numOutput = metricTerm(ctx, "numOutputRows")
    // Set the next index before `consume`, because the stop check after it can return.
    s"""
       |while ($limitNotReachedCond ($hasMoreRows || $input.hasNext())) {
       |  if (!$hasMoreRows) {
       |    $row = (InternalRow) $input.next();
       |    InternalRow $loadRow = $row;
       |    $loadInputRow
       |    $nextIndex = $firstIndex;
       |    $hasMoreRows = $nextIndex < $numRows;
       |    if (!$hasMoreRows) continue;
       |  }
       |  int $index = $nextIndex++;
       |  $hasMoreRows = $nextIndex < $numRows;
       |  $numOutput.add(1);
       |  $readElements
       |  ${consume(ctx, childColumns ++ values ++ ordinality)}
       |  $shouldStopCheckCode
       |}
     """.stripMargin
  }

  /**
   * Generate code for a regular [[IterableOnce]] returning [[Generator]].
   */
  private def codeGenIterableOnce(
      ctx: CodegenContext,
      e: Expression,
      requiredInput: Seq[ExprCode]): String = {

    // Generate the code for the generator
    val data = e.genCode(ctx)

    // Generate looping variables.
    val iterator = ctx.freshName("iterator")
    val hasNext = ctx.freshName("hasNext")
    val current = ctx.freshName("row")

    // Add a check if the generate outer flag is true.
    val checks = optionalCode(outer, s"!$hasNext")
    val values = e.dataType match {
      case ArrayType(st: StructType, nullable) =>
        st.fields.toImmutableArraySeq.zipWithIndex.map { case (f, i) =>
          codeGenAccessor(ctx, current, s"st_col${i}", s"$i", f.dataType, f.nullable, checks)
        }
    }

    // In case of outer=true we need to make sure the loop is executed at-least-once when the
    // iterator contains no input. We do this by adding an 'outer' variable which guarantees
    // execution of the first iteration even if there is no input. Evaluation of the iterator is
    // prevented by checks in the next() and accessor code.
    val numOutput = metricTerm(ctx, "numOutputRows")
    if (outer) {
      val outerVal = ctx.freshName("outer")
      s"""
         |${data.code}
         |scala.collection.Iterator<InternalRow> $iterator = ${data.value}.iterator();
         |boolean $outerVal = true;
         |while ($iterator.hasNext() || $outerVal) {
         |  $numOutput.add(1);
         |  boolean $hasNext = $iterator.hasNext();
         |  InternalRow $current = (InternalRow)($hasNext? $iterator.next() : null);
         |  $outerVal = false;
         |  ${consume(ctx, requiredInput ++ values)}
         |}
      """.stripMargin
    } else {
      s"""
         |${data.code}
         |scala.collection.Iterator<InternalRow> $iterator = ${data.value}.iterator();
         |while ($iterator.hasNext()) {
         |  $numOutput.add(1);
         |  InternalRow $current = (InternalRow)($iterator.next());
         |  ${consume(ctx, requiredInput ++ values)}
         |}
      """.stripMargin
    }
  }

  /**
   * Generates the loop for [[GapFillRows]], which may make many rows from one input row. Like the
   * UNNEST loop, it starts its stage. The current input row and the iterator over its rows are
   * fields, so the loop can return after any output row and continue on the next call, and the
   * rows of one input row are never all in memory at once. The loop also stops when a downstream
   * LIMIT has all its rows. It reads the next input row only after the last row of the current
   * one, so the current input row stays valid while its rows are made.
   *
   * The work for each input row is one method of the generated class, which takes the input row
   * and sets the iterator field, so a wide input does not push the loop past the 8000 bytes
   * HotSpot JIT-compiles. In it, the generator reads the input columns as variables, read from the
   * input row, as it reads the variables of a child in its stage. Code that reads variables is not
   * split into other methods, so the whole generator stays in this method, where the variables
   * are declared. As `consume` does for the columns that its parent reads, the method reads each
   * column that the generator reads once, before the code of the generator, so a column that the
   * generator reads twice is declared once. The required child columns are read for every output
   * row, after the loop may have returned, so they read the field.
   */
  private def codeGenManyRows(ctx: CodegenContext, manyRows: GapFillRows): String = {
    val input = ctx.addMutableState(
      javaType = "scala.collection.Iterator",
      variableName = "input",
      initFunc = v => s"$v = inputs[0];",
      forceInline = true)
    val row = ctx.addMutableState("InternalRow", "generateRow", forceInline = true)
    val rows = ctx.addMutableState("scala.collection.Iterator", "generatedRows",
      forceInline = true)
    val loadRow = ctx.freshName("loadRow")
    ctx.INPUT_ROW = loadRow
    ctx.currentVars = null
    val inputColumns = child.output.zipWithIndex.map { case (attr, i) =>
      BoundReference(i, attr.dataType, attr.nullable).genCode(ctx)
    }
    ctx.INPUT_ROW = null
    ctx.currentVars = inputColumns
    val readInputColumns =
      evaluateRequiredVariables(child.output, inputColumns, generator.references)
    val data = manyRows.genCode(ctx)
    ctx.currentVars = null
    ctx.INPUT_ROW = row
    val childColumns = BindReferences.bindReferences[Expression](requiredChildOutput, child.output)
      .map(_.genCode(ctx))
    val schema = manyRows.dataType.asInstanceOf[ArrayType].elementType.asInstanceOf[StructType]
    val current = ctx.freshName("generatedRow")
    val values = schema.fields.toImmutableArraySeq.zipWithIndex.map { case (field, i) =>
      codeGenAccessor(ctx, current, s"st_col${i}", s"$i", field.dataType, field.nullable, Nil)
    }
    val loadName = ctx.freshName("generateLoad")
    val load = ctx.addNewFunction(loadName,
      s"""
         |private void $loadName(InternalRow $loadRow) {
         |  $readInputColumns
         |  ${data.code}
         |  $rows = ${data.value};
         |}
       """.stripMargin)
    val numOutput = metricTerm(ctx, "numOutputRows")
    s"""
       |while ($limitNotReachedCond (($rows != null && $rows.hasNext()) || $input.hasNext())) {
       |  if ($rows == null || !$rows.hasNext()) {
       |    $row = (InternalRow) $input.next();
       |    $load($row);
       |    continue;
       |  }
       |  $numOutput.add(1);
       |  InternalRow $current = (InternalRow) $rows.next();
       |  ${consume(ctx, childColumns ++ values)}
       |  $shouldStopCheckCode
       |}
     """.stripMargin
  }

  /**
   * Generate accessor code for ArrayData and InternalRows.
   */
  private def codeGenAccessor(
      ctx: CodegenContext,
      source: String,
      name: String,
      index: String,
      dt: DataType,
      nullable: Boolean,
      initialChecks: Seq[String]): ExprCode = {
    val value = ctx.freshName(name)
    val javaType = CodeGenerator.javaType(dt)
    val getter = CodeGenerator.getValue(source, dt, index)
    val checks = initialChecks ++ optionalCode(nullable, s"$source.isNullAt($index)")
    if (checks.nonEmpty) {
      val isNull = ctx.freshName("isNull")
      val code =
        code"""
           |boolean $isNull = ${checks.mkString(" || ")};
           |$javaType $value = $isNull ? ${CodeGenerator.defaultValue(dt)} : $getter;
         """.stripMargin
      ExprCode(code, JavaCode.isNullVariable(isNull), JavaCode.variable(value, dt))
    } else {
      ExprCode(code"$javaType $value = $getter;", FalseLiteral, JavaCode.variable(value, dt))
    }
  }

  private def optionalCode(condition: Boolean, code: => String): Seq[String] = {
    if (condition) Seq(code)
    else Seq.empty
  }

  override protected def withNewChildInternal(newChild: SparkPlan): GenerateExec =
    copy(child = newChild)
}
