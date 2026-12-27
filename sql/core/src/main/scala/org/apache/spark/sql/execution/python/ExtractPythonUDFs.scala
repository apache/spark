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

package org.apache.spark.sql.execution.python

import scala.collection.mutable
import scala.collection.mutable.ArrayBuffer

import org.apache.spark.SparkException
import org.apache.spark.api.python.PythonEvalType
import org.apache.spark.internal.Logging
import org.apache.spark.internal.LogKeys.REASON
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.PythonUDF.{canonicalizeDeterministic,
  correctEvalType, isScalarPythonUDF}
import org.apache.spark.sql.catalyst.expressions.aggregate.AggregateExpression
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreePattern._
import org.apache.spark.sql.catalyst.util.TypeUtils


/**
 * Extracts all the Python UDFs in logical aggregate, which depends on aggregate expression or
 * grouping key, or doesn't depend on any above expressions, evaluate them after aggregate.
 */
object ExtractPythonUDFFromAggregate extends Rule[LogicalPlan] {

  /**
   * Returns whether the expression could only be evaluated within aggregate.
   */
  private def belongAggregate(e: Expression, agg: Aggregate): Boolean = {
    e.isInstanceOf[AggregateExpression] ||
      agg.groupingExpressions.exists(_.semanticEquals(e))
  }

  private def hasPythonUdfOverAggregate(expr: Expression, agg: Aggregate): Boolean = {
    expr.exists {
      e => isScalarPythonUDF(e) && (e.references.isEmpty || e.exists(belongAggregate(_, agg)))
    }
  }

  private def extract(agg: Aggregate): LogicalPlan = {
    val projList = new ArrayBuffer[NamedExpression]()
    val aggExpr = new ArrayBuffer[NamedExpression]()
    // Equal deterministic expressions share an alias, so that equal calls over them stay equal
    // and are evaluated once.
    val aliases = mutable.HashMap[Expression, NamedExpression]()
    agg.aggregateExpressions.foreach { expr =>
      if (hasPythonUdfOverAggregate(expr, agg)) {
        // Python UDF can only be evaluated after aggregate
        val newE = expr transformDown {
          case e: Expression if belongAggregate(e, agg) =>
            val alias = e match {
              case a: NamedExpression => a
              case o if o.deterministic =>
                aliases.getOrElseUpdate(o.canonicalized, Alias(o, "agg")())
              case o => Alias(e, "agg")()
            }
            if (!aggExpr.exists(_.exprId == alias.exprId)) {
              aggExpr += alias
            }
            alias.toAttribute
        }
        projList += newE.asInstanceOf[NamedExpression]
      } else {
        aggExpr += expr
        projList += expr.toAttribute
      }
    }
    // There is no Python UDF over aggregate expression
    Project(projList.toSeq, agg.copy(aggregateExpressions = aggExpr.toSeq))
  }

  def apply(plan: LogicalPlan): LogicalPlan = plan.transformUpWithPruning(
    _.containsAllPatterns(PYTHON_UDF, AGGREGATE)) {
    case agg: Aggregate if agg.aggregateExpressions.exists(hasPythonUdfOverAggregate(_, agg)) =>
      extract(agg)
  }
}

/**
 * Extracts PythonUDFs in logical aggregate, which are used in grouping keys, evaluate them
 * before aggregate.
 * This must be executed after `ExtractPythonUDFFromAggregate` rule and before `ExtractPythonUDFs`.
 */
object ExtractGroupingPythonUDFFromAggregate extends Rule[LogicalPlan] {
  private def hasScalarPythonUDF(e: Expression): Boolean = {
    e.exists(isScalarPythonUDF)
  }

  private def extract(agg: Aggregate): LogicalPlan = {
    val projList = new ArrayBuffer[NamedExpression]()
    val groupingExpr = new ArrayBuffer[Expression]()
    val attributeMap = mutable.HashMap[PythonUDF, NamedExpression]()

    agg.groupingExpressions.foreach { expr =>
      if (hasScalarPythonUDF(expr)) {
        val newE = expr transformDown {
          case p: PythonUDF =>
            // This is just a sanity check, the rule PullOutNondeterministic should
            // already pull out those nondeterministic expressions.
            assert(p.udfDeterministic, "Non-deterministic PythonUDFs should not appear " +
              "in grouping expression")
            val canonicalized = p.canonicalized.asInstanceOf[PythonUDF]
            if (attributeMap.contains(canonicalized)) {
              attributeMap(canonicalized)
            } else {
              val alias = Alias(p, "groupingPythonUDF")()
              projList += alias
              attributeMap += ((canonicalized, alias.toAttribute))
              alias.toAttribute
            }
        }
        groupingExpr += newE
      } else {
        groupingExpr += expr
      }
    }
    val aggExpr = agg.aggregateExpressions.map { expr =>
      expr.transformUp {
        // PythonUDF over aggregate was pull out by ExtractPythonUDFFromAggregate.
        // PythonUDF here should be either
        // 1. Argument of an aggregate function.
        //    CheckAnalysis guarantees the arguments are deterministic.
        // 2. PythonUDF in grouping key. Grouping key must be deterministic.
        // 3. PythonUDF not in grouping key. It is either no arguments or with grouping key
        // in its arguments. Such PythonUDF was pull out by ExtractPythonUDFFromAggregate, too.
        case p: PythonUDF if p.udfDeterministic =>
          val canonicalized = p.canonicalized.asInstanceOf[PythonUDF]
          attributeMap.getOrElse(canonicalized, p)
      }.asInstanceOf[NamedExpression]
    }
    agg.copy(
      groupingExpressions = groupingExpr.toSeq,
      aggregateExpressions = aggExpr,
      child = Project((projList ++ agg.child.output).toSeq, agg.child))
  }

  def apply(plan: LogicalPlan): LogicalPlan = plan.transformUpWithPruning(
    _.containsAllPatterns(PYTHON_UDF, AGGREGATE)) {
    case agg: Aggregate if agg.groupingExpressions.exists(hasScalarPythonUDF(_)) =>
      extract(agg)
  }
}

/**
 * Extracts PythonUDFs from operators, rewriting the query plan so that the UDF can be evaluated
 * alone in a batch.
 *
 * Only extracts the PythonUDFs that could be evaluated in Python (the single child is PythonUDFs
 * or all the children could be evaluated in JVM).
 *
 * This has the limitation that the input to the Python UDF is not allowed include attributes from
 * multiple child operators.
 */
object ExtractPythonUDFs extends Rule[LogicalPlan] with Logging {

  private type EvalType = Int
  private type EvalTypeChecker = EvalType => Boolean

  private def hasScalarPythonUDF(e: Expression): Boolean = {
    e.exists(isScalarPythonUDF)
  }

  /**
   * Return true if we should extract the current expression, including all of its current
   * children (including UDF expression, and all others), to a logical node.
   * The children of the expression can be UDF expressions, this would be nested chaining.
   * If child UDF expressions were already extracted before, then this will just extract
   * the current UDF expression, so they will end up in separate logical nodes. The child
   * expressions will have been transformed to Attribute expressions referencing the child plan
   * node's output.
   *
   * Return false if there is no single continuous chain of UDFs that can be extracted:
   * - if there are other expression in-between, return false. In
   *   below example, the caller will have to extract bar(baz()) separately first:
   *   Query: foo(1 + bar(baz()))
   *   Plan:
   *   - PythonUDF (foo)
   *      - Project
   *         - PythonUDF (bar)
   *           - PythonUDF (baz)
   * - if the eval types of the UDF expressions in the chain differ, return false.
   * - if the element-wise nesting depths of the UDF expressions in the chain differ, return false.
   *   The worker runs a chain as one function under the outermost UDF's depth. In
   *   transform(arr, x -> transform(f(x), y -> g(y))), g lifts to depth 2 and f to depth 1.
   * - if a UDF has more than one child, e.g. foo(bar(), baz()), return false
   * If we return false here, the expectation is that the recursive calls of
   * collectEvaluableUDFsFromExpressions will then visit the children and extract them first to
   * separate nodes.
   */
  @scala.annotation.tailrec
  private def shouldExtractUDFExpressionTree(
      e: PythonUDF,
      pythonUDFArrowFallbackOnUDT: Boolean): Boolean = {
    e.children match {
      case Seq(child: PythonUDF) =>
        correctEvalType(e, pythonUDFArrowFallbackOnUDT) ==
          correctEvalType(child, pythonUDFArrowFallbackOnUDT) &&
          e.elementwiseNestingDepth == child.elementwiseNestingDepth &&
          shouldExtractUDFExpressionTree(child, pythonUDFArrowFallbackOnUDT)
      // Python UDF can't be evaluated directly in JVM
      case children => !children.exists(hasScalarPythonUDF)
    }
  }

  /**
   * We use the following terminology:
   * - chaining is the act of combining multiple UDFs into a single logical node. This can be
   *   accomplished in different cases, for example:
   *   - parallel chaining: if the UDFs are siblings, e.g., foo(x), bar(x),
   *     where multiple independent UDFs are evaluated together over the same input
   *   - nested chaining: if the UDFs are nested, e.g., foo(bar(...)),
   *     where the output of one UDF feeds into the next in a sequential pipeline
   *
   * collectEvaluableUDFsFromExpressions returns a list of UDF expressions that can be planned
   * together into one plan node. collectEvaluableUDFsFromExpressions will be called multiple times
   * by recursive calls of extract(plan), until no more evaluable UDFs are found.
   *
   * As an example, consider the following expression tree:
   * udf1(udf2(udf3(x)), udf4(x))), where all UDFs are PythonUDFs of the same evaltype.
   * We can only fuse UDFs of the same eval type, and never UDFs of SQL_SCALAR_PANDAS_ITER_UDF.
   * The following udf expressions will be returned:
   * - First, we will return Seq(udf3, udf4), as these two UDFs must be evaluated first.
   *   We return both in one Seq, as it is possible to do parallel fusing for udf3 an udf4.
   * - As we can only chain UDFs with exactly one child, we will not fuse udf2 with its children.
   *   But we can chain udf1 and udf2, so a later call to collectEvaluableUDFsFromExpressions will
   *   return Seq(udf1, udf2).
   */
  private def collectEvaluableUDFsFromExpressions(
      expressions: Seq[Expression],
      pythonUDFArrowFallbackOnUDT: Boolean): Seq[PythonUDF] = {
    // If first UDF is SQL_SCALAR_PANDAS_ITER_UDF or SQL_SCALAR_ARROW_ITER_UDF,
    // then only return this UDF,
    // otherwise check if subsequent UDFs are of the same type as the first UDF. (since we can only
    // extract UDFs of the same eval type)

    var firstVisitedScalarUDFEvalType: Option[Int] = None

    def canChainWithParallelUDFs(evalType: Int): Boolean = {
      if (evalType == PythonEvalType.SQL_SCALAR_PANDAS_ITER_UDF ||
        evalType == PythonEvalType.SQL_SCALAR_ARROW_ITER_UDF ||
        // The lifted iterator flavors carry the same one-UDF-per-operator constraint as their base
        // iterator types: the worker feeds a single iterator UDF, so they must not be
        // parallel-fused with siblings (e.g. `transform(arr, x -> f(x) + g(x))` for iterator UDFs).
        evalType == PythonEvalType.SQL_SCALAR_PANDAS_ITER_ELEMENTWISE_UDF ||
        evalType == PythonEvalType.SQL_SCALAR_ARROW_ITER_ELEMENTWISE_UDF) {
        false
      } else {
        evalType == firstVisitedScalarUDFEvalType.get
      }
    }

    def collectEvaluableUDFs(expr: Expression): Seq[PythonUDF] = expr match {
      case udf: PythonUDF if isScalarPythonUDF(udf)
        && shouldExtractUDFExpressionTree(udf, pythonUDFArrowFallbackOnUDT)
        && firstVisitedScalarUDFEvalType.isEmpty =>
        firstVisitedScalarUDFEvalType = Some(correctEvalType(udf, pythonUDFArrowFallbackOnUDT))
        Seq(udf)
      case udf: PythonUDF if isScalarPythonUDF(udf)
        && shouldExtractUDFExpressionTree(udf, pythonUDFArrowFallbackOnUDT)
        && canChainWithParallelUDFs(correctEvalType(udf, pythonUDFArrowFallbackOnUDT)) =>
        Seq(udf)
      case e => e.children.flatMap(collectEvaluableUDFs)
    }

    expressions.flatMap(collectEvaluableUDFs)
  }

  def apply(plan: LogicalPlan): LogicalPlan = plan match {
    // SPARK-26293: A subquery will be rewritten into join later, and will go through this rule
    // eventually. Here we skip subquery, as Python UDF only needs to be extracted once.
    case s: Subquery if s.correlated => plan

    case _ => plan.transformUpWithPruning(
      // All cases must contain pattern PYTHON_UDF. PythonUDFs are member fields of BatchEvalPython
      // and ArrowEvalPython.
      _.containsPattern(PYTHON_UDF)) {
      // A safe guard. `ExtractPythonUDFs` only runs once, so we will not hit `BatchEvalPython` and
      // `ArrowEvalPython` in the input plan. However if we hit them, we must skip them, as we can't
      // extract Python UDFs from them.
      case p: BatchEvalPython => p
      case p: ArrowEvalPython => p

      // An UPDATE or a MERGE that is not rewritten as a row-level operation does not run. The
      // planner rejects it, and it names the table only when the table is the command's child.
      case u: UpdateTable => u
      case m: MergeIntoTable => m

      // A DELETE that is not rewritten as a row-level operation does not read its table: the
      // planner expects the table as its child, and translates the condition into filters for the
      // data source or rejects the DELETE. A Python UDF left in the condition cannot be translated.
      case d: DeleteFromTable => d
      // A row-level write never evaluates its condition. The planner plans only its query, which
      // evaluates the condition itself.
      case w: RowLevelWrite => w

      case plan: LogicalPlan => extract(plan)
    }
  }

  /**
   * Extract all the PythonUDFs from the current operator and evaluate them before the operator.
   */
  private def extract(plan: LogicalPlan): LogicalPlan = {
    val pythonUDFArrowFallbackOnUDT = conf.pythonUDFArrowFallbackOnUDT

    // An `ExpressionSet` keeps every nondeterministic expression, so a nondeterministic call
    // that the operator holds twice, as when a `Column` is selected twice, is in it twice. It is
    // one call, with one `resultId`, and is evaluated once.
    val udfs0 = ExpressionSet(
      collectEvaluableUDFsFromExpressions(plan.expressions, pythonUDFArrowFallbackOnUDT))
      // ignore the PythonUDF that come from second/third aggregate, which is not used
      .filter(udf => udf.references.subsetOf(plan.inputSet))
      .toSeq.asInstanceOf[Seq[PythonUDF]].distinct
    // Evaluate together only the UDFs that need the same condition (see `EvalOnlyWhen`), and
    // the others in later calls of `extract`.
    val conditions = EvalOnlyWhen.udfConditions(
      plan.expressions,
      isScalarPythonUDF,
      e => canonicalizeDeterministic(e.asInstanceOf[PythonUDF]))
    def conditionOf(udf: PythonUDF): Option[Expression] =
      conditions.getOrElse(canonicalizeDeterministic(udf), None)
    def sameCondition(a: Option[Expression], b: Option[Expression]): Boolean =
      a.isDefined == b.isDefined && a.forall(x => b.exists(_.semanticEquals(x)))
    // The condition of the group is the first UDF's; the eval node below reuses this value.
    val groupCondition = udfs0.headOption.flatMap(conditionOf)
    val udfs = udfs0.filter(udf => sameCondition(conditionOf(udf), groupCondition))
    if (udfs.isEmpty) {
      // If there aren't any, we are done.
      plan
    } else {
      // The results of the UDFs under each child, because a UDF with no input is under each.
      val childAttributeMaps = plan.children.map(_ => mutable.HashMap[PythonUDF, Expression]())
      // Rewrite the child that has the input required for the UDF
      val newChildren = plan.children.zipWithIndex.map { case (child, childIndex) =>
        // Pick the UDF we are going to evaluate
        val validUdfs = udfs.filter { udf =>
          // Check to make sure that the UDF can be evaluated with only the input of this child.
          udf.references.subsetOf(child.outputSet)
        }
        if (validUdfs.nonEmpty) {
          require(
            validUdfs.forall(isScalarPythonUDF),
            "Can only extract scalar vectorized udf or sql batch udf")

          val resultAttrs = validUdfs.zipWithIndex.map { case (u, i) =>
            AttributeReference(s"pythonUDF$i", u.dataType)()
          }

          val evalTypes = validUdfs.map(correctEvalType(_, pythonUDFArrowFallbackOnUDT)).toSet
          if (evalTypes.size != 1) {
            throw SparkException.internalError(
              "Expected udfs have the same evalType but got different evalTypes: " +
              evalTypes.mkString(","))
          }
          val evalType = evalTypes.head
          val evalCondition = groupCondition.filter(_.references.subsetOf(child.outputSet))
          val evaluation = evalType match {
            case PythonEvalType.SQL_BATCHED_UDF =>
              if (validUdfs.exists(_.evalType != PythonEvalType.SQL_BATCHED_UDF)) {
                // Use BatchEvalPython if UDT is detected
                logWarning(log"Arrow optimization disabled due to " +
                  log"${MDC(REASON, "UDT or UUID input or return type")}. " +
                  log"Falling back to non-Arrow-optimized UDF execution.")
              }
              BatchEvalPython(validUdfs, child.output, resultAttrs, child, evalCondition)
            case PythonEvalType.SQL_SCALAR_PANDAS_UDF
                 | PythonEvalType.SQL_SCALAR_PANDAS_ITER_UDF
                 | PythonEvalType.SQL_ARROW_BATCHED_UDF
                 | PythonEvalType.SQL_ARROW_ELEMENTWISE_UDF
                 | PythonEvalType.SQL_BATCHED_ELEMENTWISE_UDF
                 | PythonEvalType.SQL_SCALAR_PANDAS_ELEMENTWISE_UDF
                 | PythonEvalType.SQL_SCALAR_PANDAS_ITER_ELEMENTWISE_UDF
                 | PythonEvalType.SQL_SCALAR_ARROW_ELEMENTWISE_UDF
                 | PythonEvalType.SQL_SCALAR_ARROW_ITER_ELEMENTWISE_UDF
                 | PythonEvalType.SQL_SCALAR_ARROW_UDF
                 | PythonEvalType.SQL_SCALAR_ARROW_ITER_UDF =>
              ArrowEvalPython(validUdfs, child.output, resultAttrs, child, evalType, evalCondition)
            case _ =>
              throw SparkException.internalError("Unexpected UDF evalType")
          }

          val results = validUdfs.map(canonicalizeDeterministic).zip(resultAttrs)
          childAttributeMaps(childIndex) ++= results
          evaluation
        } else {
          child
        }
      }
      // The result of each UDF under the last child that evaluates it.
      val attributeMap = childAttributeMaps.flatten.toMap
      // Other cases are disallowed as they are ambiguous or would require a cartesian
      // product.
      udfs.map(canonicalizeDeterministic).filterNot(attributeMap.contains).foreach { udf =>
        throw SparkException.internalError(
          s"Invalid PythonUDF $udf, requires attributes from more than one child.")
      }

      // The outermost reader of results of this pass is evaluated later, under the last child that
      // has its input. It and the UDFs in it read the results there; others read the last child's.
      def rewrite(e: Expression, readerChild: Int): Expression = e match {
        case p: PythonUDF =>
          val key = canonicalizeDeterministic(p)
          attributeMap.get(key) match {
            case Some(result) =>
              childAttributeMaps.lift(readerChild).flatMap(_.get(key)).getOrElse(result)
            case None =>
              val child =
                if (readerChild >= 0) readerChild
                else plan.children.lastIndexWhere(c => p.references.subsetOf(c.outputSet))
              p.mapChildren(rewrite(_, child))
          }
        case _ => e.mapChildren(rewrite(_, readerChild))
      }
      val rewritten =
        plan.withNewChildren(newChildren).mapExpressions(rewrite(_, readerChild = -1))

      // extract remaining python UDFs recursively
      val newPlan = extract(rewritten)
      if (newPlan.output != plan.output) {
        // Trim away the new UDF value if it was only used for filtering or something.
        Project(plan.output, newPlan)
      } else {
        newPlan
      }
    }
  }
}

/**
 * Extracts PythonUDTFs from operators, rewriting the query plan so that UDTFs can be evaluated.
 */
object ExtractPythonUDTFs extends Rule[LogicalPlan] {
  def apply(plan: LogicalPlan): LogicalPlan = plan match {
    // A correlated subquery will be rewritten into join later, and will go through this rule
    // eventually. Here we skip subquery, as Python UDTFs only need to be extracted once.
    case s: Subquery if s.correlated => plan

    case _ => plan.transformUpWithPruning(_.containsPattern(GENERATE)) {
      case g @ Generate(func: PythonUDTF, _, outer, _, _, child) =>
        evalPythonUDTF(func, g.requiredChildOutput, g.nullableOutput, child, outer, None)

      // The last column of the Generate is the column of the marker.
      case g @ Generate(GeneratedRowMarker(func: PythonUDTF), _, outer, _, _, child) =>
        val output = g.nullableOutput
        evalPythonUDTF(func, g.requiredChildOutput, output.init, child, outer, Some(output.last))
    }
  }

  private def evalPythonUDTF(
      func: PythonUDTF,
      requiredChildOutput: Seq[Attribute],
      resultAttrs: Seq[Attribute],
      child: LogicalPlan,
      outer: Boolean,
      generatedRowMarker: Option[Attribute]): LogicalPlan = func.evalType match {
    case PythonEvalType.SQL_TABLE_UDF =>
      BatchEvalPythonUDTF(
        func, requiredChildOutput, resultAttrs, child, outer, generatedRowMarker)
    // The element schema can be inferred by analyze(), after the Python UDTF is created.
    case PythonEvalType.SQL_ARROW_TABLE_UDF if TypeUtils.containsUuid(func.elementSchema) ||
        func.children.exists(c => TypeUtils.containsUuid(c.dataType)) =>
      BatchEvalPythonUDTF(
        func, requiredChildOutput, resultAttrs, child, outer, generatedRowMarker)
    // The padding of `outer` assumes each output group belongs to one input row, which does not
    // hold for an Arrow UDTF that receives whole batches. CheckAnalysis rejects such lateral joins.
    case PythonEvalType.SQL_ARROW_UDTF if outer =>
      throw SparkException.internalError(
        s"An outer Generate is not supported for an Arrow UDTF: ${func.name}")
    case PythonEvalType.SQL_ARROW_TABLE_UDF | PythonEvalType.SQL_ARROW_UDTF =>
      ArrowEvalPythonUDTF(
        func, requiredChildOutput, resultAttrs, child, func.evalType, outer, generatedRowMarker)
    case _ =>
      throw SparkException.internalError(s"Unsupported UDTF eval type: ${func.evalType}")
  }
}
