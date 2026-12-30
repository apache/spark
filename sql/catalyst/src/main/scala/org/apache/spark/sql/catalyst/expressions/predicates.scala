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

import scala.collection.immutable
import scala.collection.immutable.TreeSet

import org.apache.spark.SparkUnsupportedOperationException
import org.apache.spark.internal.Logging
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.analysis.{TypeCheckResult, UnresolvedPlanId}
import org.apache.spark.sql.catalyst.analysis.TypeCheckResult.DataTypeMismatch
import org.apache.spark.sql.catalyst.expressions.BindReferences.bindReference
import org.apache.spark.sql.catalyst.expressions.Cast._
import org.apache.spark.sql.catalyst.expressions.aggregate.AggregateExpression
import org.apache.spark.sql.catalyst.expressions.codegen._
import org.apache.spark.sql.catalyst.expressions.codegen.Block._
import org.apache.spark.sql.catalyst.plans.{InnerLike, LeftExistence, LeftOuter, LeftSingle, RightOuter}
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Filter, GlobalLimit, Join, LeafNode, LocalLimit, LogicalPlan, Offset, Project, Sample, Sort, Union}
import org.apache.spark.sql.catalyst.trees.TreePattern._
import org.apache.spark.sql.catalyst.util.{CollationFactory, TypeUtils}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.internal.connector.InferredFilter
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String
import org.apache.spark.util.ArrayImplicits._
import org.apache.spark.util.SparkStringUtils.truncatedString

/**
 * A base class for generated/interpreted predicate
 */
abstract class BasePredicate extends ExpressionsEvaluator {
  def eval(r: InternalRow): Boolean
}

case class InterpretedPredicate(expression: Expression) extends BasePredicate {
  private[this] val subExprEliminationEnabled = SQLConf.get.subexpressionEliminationEnabled
  private[this] val expr = prepareExpressions(Seq(expression), subExprEliminationEnabled).head

  override def eval(r: InternalRow): Boolean = {
    if (subExprEliminationEnabled) {
      runtime.setInput(r)
    }

    expr.eval(r).asInstanceOf[Boolean]
  }

  override def initialize(partitionIndex: Int): Unit = {
    initializeExprs(Seq(expr), partitionIndex)
  }
}

/**
 * An [[Expression]] that returns a boolean value.
 */
trait Predicate extends Expression {
  override def dataType: DataType = BooleanType

  override def contextIndependentFoldable: Boolean = children.forall(_.contextIndependentFoldable)
}

/**
 * The factory object for `BasePredicate`.
 */
object Predicate extends CodeGeneratorWithInterpretedFallback[Expression, BasePredicate] {

  override protected def createCodeGeneratedObject(in: Expression): BasePredicate = {
    GeneratePredicate.generate(in, SQLConf.get.subexpressionEliminationEnabled)
  }

  override protected def createInterpretedObject(in: Expression): BasePredicate = {
    InterpretedPredicate(in)
  }

  def createInterpreted(e: Expression): InterpretedPredicate = InterpretedPredicate(e)

  /**
   * Returns a BasePredicate for an Expression, which will be bound to `inputSchema`.
   */
  def create(e: Expression, inputSchema: Seq[Attribute]): BasePredicate = {
    createObject(bindReference(e, inputSchema))
  }

  /**
   * Returns a BasePredicate for a given bound Expression.
   */
  def create(e: Expression): BasePredicate = {
    createObject(e)
  }
}

/**
 * Builds a predicate whose AND, OR and IF still skip the parts they do not need. The generated
 * predicate skips subexpression elimination, which would run a repeated part first. The
 * interpreted fallback, used when code generation is off or fails, keeps subexpression
 * elimination, but runs a shared part only when an operand reaches it.
 */
private[sql] object ShortCircuitPredicate
    extends CodeGeneratorWithInterpretedFallback[Expression, BasePredicate] {

  def create(e: Expression, inputSchema: Seq[Attribute]): BasePredicate =
    createObject(bindReference(e, inputSchema))

  override protected def createCodeGeneratedObject(in: Expression): BasePredicate =
    GeneratePredicate.generate(in, useSubexprElimination = false)

  override protected def createInterpretedObject(in: Expression): BasePredicate =
    InterpretedPredicate(in)
}

trait PredicateHelper extends AliasHelper with Logging {
  protected def splitConjunctivePredicates(condition: Expression): Seq[Expression] = {
    condition match {
      case And(cond1, cond2) =>
        splitConjunctivePredicates(cond1) ++ splitConjunctivePredicates(cond2)
      case other => other :: Nil
    }
  }

  /**
   * Find the origin of where the input references of expression exp were scanned in the tree of
   * plan, and if they originate from a single leaf node.
   * Returns optional tuple with Expression, undoing any projections and aliasing that has been done
   * along the way from plan to origin, and the origin LeafNode plan from which all the exp
   */
  def findExpressionAndTrackLineageDown(
      exp: Expression,
      plan: LogicalPlan): Option[(Expression, LogicalPlan)] =
    findExpressionAndTrackAllLineagesDown(exp, plan).headOption

  /**
   * Like [[findExpressionAndTrackLineageDown]], but returns every lineage, not only the first one.
   * It follows each branch of a union, and each child that has the references of exp. With
   * `strict`, it returns no lineage at all if it cannot follow exp down one of those.
   */
  def findExpressionAndTrackAllLineagesDown(
      exp: Expression,
      plan: LogicalPlan,
      strict: Boolean = false): Seq[(Expression, LogicalPlan)] = {
    if (exp.references.isEmpty) return Nil

    // The lineages of each expression in the plan it is paired with.
    def lineages(pairs: Seq[(Expression, LogicalPlan)]): Seq[(Expression, LogicalPlan)] = {
      val found = pairs.map { case (e, p) => findExpressionAndTrackAllLineagesDown(e, p, strict) }
      if (strict && found.exists(_.isEmpty)) Nil else found.flatten
    }

    plan match {
      case p: Project =>
        val aliases = getAliasMap(p)
        findExpressionAndTrackAllLineagesDown(replaceAlias(exp, aliases), p.child, strict)
      // we can unwrap only if there are row projections, and no aggregation operation
      case a: Aggregate =>
        val aliasMap = getAliasMap(a)
        findExpressionAndTrackAllLineagesDown(replaceAlias(exp, aliasMap), a.child, strict)
      case l: LeafNode if exp.references.subsetOf(l.outputSet) =>
        Seq((exp, l))
      case u: Union =>
        val index = u.output.indexWhere(_.semanticEquals(exp))
        if (index > -1) lineages(u.children.map(child => (child.output(index), child))) else Nil
      case other =>
        lineages(other.children.filter(child => exp.references.subsetOf(child.outputSet))
          .map(child => (exp, child)))
    }
  }

  protected def splitDisjunctivePredicates(condition: Expression): Seq[Expression] = {
    condition match {
      case Or(cond1, cond2) =>
        splitDisjunctivePredicates(cond1) ++ splitDisjunctivePredicates(cond2)
      case other => other :: Nil
    }
  }

  /**
   * Builds a balanced output predicate in bottom up approach, by applying binary operator op
   * pair by pair on input predicates exprs recursively.
   * Example:  exprs = [a, b, c, d], op = And, returns (a And b) And (c And d)
   * exprs = [a, b, c, d, e, f], op = And, returns ((a And b) And (c And d)) And (e And f)
   */
  protected def buildBalancedPredicate(
      expressions: Seq[Expression], op: (Expression, Expression) => Expression): Expression = {
    assert(expressions.nonEmpty)
    // Indexing a linear sequence, such as a List, would make each pass quadratic.
    var currentResult: IndexedSeq[Expression] = expressions.toIndexedSeq
    while (currentResult.size != 1) {
      var i = 0
      val nextResult = new Array[Expression](currentResult.size / 2 + currentResult.size % 2)
      while (i < currentResult.size) {
        nextResult(i / 2) = if (i + 1 == currentResult.size) {
          currentResult(i)
        } else {
          op(currentResult(i), currentResult(i + 1))
        }
        i += 2
      }
      currentResult = nextResult.toImmutableArraySeq
    }
    currentResult.head
  }

  /**
   * Returns true if `expr` can be evaluated using only the output of `plan`.  This method
   * can be used to determine when it is acceptable to move expression evaluation within a query
   * plan.
   *
   * For example consider a join between two relations R(a, b) and S(c, d).
   *
   * - `canEvaluate(EqualTo(a,b), R)` returns `true`
   * - `canEvaluate(EqualTo(a,c), R)` returns `false`
   * - `canEvaluate(Literal(1), R)` returns `true` as literals CAN be evaluated on any plan
   */
  protected def canEvaluate(expr: Expression, plan: LogicalPlan): Boolean =
    expr.references.subsetOf(plan.outputSet)

  /**
   * Returns true iff `expr` could be evaluated as a condition within join.
   */
  protected def canEvaluateWithinJoin(expr: Expression): Boolean = expr match {
    // Non-deterministic expressions are not allowed as join conditions.
    case e if !e.deterministic => false
    case _: ListQuery | _: Exists =>
      // A ListQuery defines the query which we want to search in an IN subquery expression.
      // Currently the only way to evaluate an IN subquery is to convert it to a
      // LeftSemi/LeftAnti/ExistenceJoin by `RewritePredicateSubquery` rule.
      // It cannot be evaluated as part of a Join operator.
      // An Exists shouldn't be push into a Join operator too.
      false
    case e: SubqueryExpression =>
      // non-correlated subquery will be replaced as literal
      e.children.isEmpty
    case a: AttributeReference => true
    // PythonUDF will be executed by dedicated physical operator later.
    // For PythonUDFs that can't be evaluated in join condition, `ExtractPythonUDFFromJoinCondition`
    // will pull them out later.
    case _: PythonUDF => true
    case e: Unevaluable => false
    case e => e.children.forall(canEvaluateWithinJoin)
  }

  /**
   * The output columns of `plan` that can fail to compute. Under whole-stage codegen, a
   * projection or an aggregation computes a deterministic column for a row only when a condition
   * above first reads it, and `PushPredicateThroughNonJoin` pushes a condition below a projection
   * with the expression substituted. So a condition over such a column can fail as its expression
   * does. The columns are:
   *  - A deterministic column of a [[Project]] whose expression
   *    [[ExprUtils.canEvaluateUnconditionally]] rejects or reads such a column of its child.
   *  - A result column of an [[Aggregate]] whose expression, with each aggregate function taken
   *    as its value, is deterministic and rejected by it. Only an aggregation with grouping keys
   *    under whole-stage codegen computes it lazily, so this is conservative for the others,
   *    e.g. a global aggregation or an `ObjectHashAggregateExec`.
   *
   * These operators pass such columns of their children through:
   *  - [[Filter]] and [[Sample]].
   *  - [[LocalLimit]], [[GlobalLimit]] and [[Offset]]. A global limit or an offset passes them
   *    through only when its input has a single partition; otherwise the exchange below it
   *    computes every column, and this is conservative.
   *  - [[Sort]]. It passes them through only when the physical plan removes it as redundant, as
   *    when its child is already sorted; otherwise it computes every column, and this is
   *    conservative.
   *  - [[Join]], from both sides. Only the streamed side of a broadcast hash join passes them
   *    through; a build side, a shuffled hash join or a sort-merge join computes every column, so
   *    this is conservative for them.
   *
   * Other columns and operators do not count:
   *  - A non-deterministic column, computed for every row the operator outputs, and the grouping
   *    keys and aggregate functions of an aggregation, computed on every row it gets.
   *  - The columns through any other operator, e.g. a `Union`, `Generate`, `Deduplicate`,
   *    `Window` or `Repartition`, whose input rows get every column computed.
   *    `FinishAnalysis` removes `SubqueryAlias` and `ResolvedHint` before the rules that call
   *    this run, and a `Tail` is only at the top of a plan.
   */
  protected def failableOutput(plan: LogicalPlan): AttributeSet = plan match {
    case Project(projectList, child) =>
      val below = failableOutput(child)
      AttributeSet(projectList.collect {
        case a: Alias if a.child.deterministic &&
            (!ExprUtils.canEvaluateUnconditionally(a.child) ||
              a.child.references.exists(below.contains)) => a.toAttribute
        case a: Attribute if below.contains(a) => a
      })
    case agg: Aggregate =>
      AttributeSet(agg.aggregateExpressions.flatMap {
        case a: Alias =>
          val result = a.child.transform { case e: AggregateExpression => e.resultAttribute }
          if (result.deterministic && !ExprUtils.canEvaluateUnconditionally(result)) {
            Some(a.toAttribute)
          } else {
            None
          }
        case _ => None
      })
    case j: Join => failableOutput(j.left) ++ failableOutput(j.right)
    case _: Filter | _: Sample | _: LocalLimit | _: GlobalLimit | _: Offset | _: Sort =>
      failableOutput(plan.children.head)
    case _ => AttributeSet.empty
  }

  /**
   * Splits conjuncts, in their written order, into the ones that may be evaluated ahead of the
   * others, by pushing them below a join, moving them into the condition of a join or combining
   * them into the filter below, and the ones that may not. A non-deterministic or throwable
   * conjunct may not, and nor may a conjunct written after it that can fail: one that
   * [[ExprUtils.canEvaluateUnconditionally]] rejects or that reads a column of `plans`, the
   * inputs of the joins or of the filter below, that can fail (see
   * `failableOutput`). It would be evaluated on rows that the conjunct before it may have
   * dropped. The conjuncts that may not move are returned in their written order.
   *
   * If `afterBarrier` is true, the conjuncts are treated as written after a conjunct outside
   * `conditions` that keeps the ones that can fail in place, such as a throwable one in the
   * condition of the join below them, so only the ones that can not fail may move. With
   * `udfsCanMove` too, a deterministic conjunct that calls a Python or external UDF and is not
   * throwable also moves, if every conjunct written before it moves. Kept above, such a conjunct
   * would not keep the ones after it in place: `PushPredicateThroughNonJoin` may push them below
   * the node that evaluates the UDF.
   */
  protected def splitMovable(
      conditions: Seq[Expression],
      plans: Seq[LogicalPlan],
      afterBarrier: Boolean = false,
      udfsCanMove: Boolean = false): (Seq[Expression], Seq[Expression]) = {
    val (leading, following) = if (afterBarrier) {
      (Nil, conditions)
    } else {
      conditions.span(cond => cond.deterministic && !cond.throwable)
    }
    lazy val failable = AttributeSet.fromAttributeSets(plans.map(failableOutput))
    def cannotFail(cond: Expression): Boolean =
      ExprUtils.canEvaluateUnconditionally(cond) && !cond.references.exists(failable.contains)
    def movableUdf(cond: Expression): Boolean =
      cond.deterministic && !cond.throwable && callsExternalUdf(cond)
    val udfPrefix = if (afterBarrier && udfsCanMove) {
      conditions.takeWhile(cond => cannotFail(cond) || movableUdf(cond)).length
    } else {
      0
    }
    val (moving, stayUp) = following.zipWithIndex.partition { case (cond, i) =>
      i < udfPrefix || cannotFail(cond)
    }
    (leading ++ moving.map(_._1), stayUp.map(_._1))
  }

  /** Returns true if `e` calls a Python or external UDF. */
  private def callsExternalUdf(e: Expression): Boolean = e.exists {
    case _: PythonUDF | _: ExternalUserDefinedFunction => true
    case _ => false
  }

  /**
   * Returns true if `condition`, the condition of a join or a filter whose inputs are `plans`, has
   * a conjunct that may not move (see [[splitMovable]]).
   */
  protected def hasImmovableConjunct(condition: Expression, plans: Seq[LogicalPlan]): Boolean =
    splitMovable(splitConjunctivePredicates(condition), plans)._2.nonEmpty

  /**
   * Returns true if `e` is non-deterministic or throwable, so that it keeps the conjuncts written
   * after it that can fail in place (see [[splitMovable]]).
   */
  protected def isBarrier(e: Expression): Boolean = !e.deterministic || e.throwable

  /**
   * Returns true if `plan` is, or has below it through inner joins, filters and projections, an
   * inner join whose condition is non-deterministic or throwable, or a filter with such a
   * condition over an inner join, possibly through filters and projections. The conditions of an
   * inner join or a filter above `plan` are written after that condition, so it removes rows
   * before they are evaluated (see the `afterBarrier` parameter of [[splitMovable]]). A filter
   * with no inner join below it, e.g. one over a scan, does not count.
   *
   * With `throughOuter`, it also looks through the left side of a left outer, left single, left
   * semi, left anti or existence join and the right side of a right outer join, on which such a
   * condition also removes rows from the join's output, e.g. a join that a subquery is rewritten
   * to over such an inner join.
   */
  protected def hasBarrierBelow(plan: LogicalPlan, throughOuter: Boolean = false): Boolean = {
    def hasInnerJoin(plan: LogicalPlan): Boolean = plan match {
      case Join(_, _, _: InnerLike, _, _) => true
      case _: Filter | _: Project => hasInnerJoin(plan.children.head)
      case _ => false
    }
    def below(plan: LogicalPlan): Boolean = hasBarrierBelow(plan, throughOuter)
    plan match {
      case Join(left, right, _: InnerLike, condition, _) =>
        condition.exists(isBarrier) || below(left) || below(right)
      case Join(left, _, LeftOuter | LeftSingle | LeftExistence(_), _, _) if throughOuter =>
        below(left)
      case Join(_, right, RightOuter, _, _) if throughOuter => below(right)
      case Filter(condition, child) =>
        (isBarrier(condition) && hasInnerJoin(child)) || below(child)
      case Project(_, child) => below(child)
      case _ => false
    }
  }

  /**
   * Returns a filter that its reference is a subset of `outputSet` and it contains the maximum
   * constraints from `condition`. This is used for predicate pushdown.
   * When there is no such filter, `None` is returned.
   */
  protected def extractPredicatesWithinOutputSet(
      condition: Expression,
      outputSet: AttributeSet): Option[Expression] = condition match {
    case And(left, right) =>
      val leftResultOptional = extractPredicatesWithinOutputSet(left, outputSet)
      val rightResultOptional = extractPredicatesWithinOutputSet(right, outputSet)
      (leftResultOptional, rightResultOptional) match {
        case (Some(leftResult), Some(rightResult)) => Some(And(leftResult, rightResult))
        case (Some(leftResult), None) => Some(leftResult)
        case (None, Some(rightResult)) => Some(rightResult)
        case _ => None
      }

    // The Or predicate is convertible when both of its children can be pushed down.
    // That is to say, if one/both of the children can be partially pushed down, the Or
    // predicate can be partially pushed down as well.
    //
    // Here is an example used to explain the reason.
    // Let's say we have
    // condition: (a1 AND a2) OR (b1 AND b2),
    // outputSet: AttributeSet(a1, b1)
    // a1 and b1 is convertible, while a2 and b2 is not.
    // The predicate can be converted as
    // (a1 OR b1) AND (a1 OR b2) AND (a2 OR b1) AND (a2 OR b2)
    // As per the logical in And predicate, we can push down (a1 OR b1).
    case Or(left, right) =>
      for {
        lhs <- extractPredicatesWithinOutputSet(left, outputSet)
        rhs <- extractPredicatesWithinOutputSet(right, outputSet)
      } yield Or(lhs, rhs)

    // Here we assume all the `Not` operators is already below all the `And` and `Or` operators
    // after the optimization rule `BooleanSimplification`, so that we don't need to handle the
    // `Not` operators here.
    case other =>
      if (other.references.subsetOf(outputSet)) {
        Some(other)
      } else {
        None
      }
  }

  // If one expression and its children are null intolerant, it is null intolerant.
  protected def isNullIntolerant(expr: Expression): Boolean =
    expr.nullIntolerant && expr.children.forall(isNullIntolerant)

  protected def outputWithNullability(
      output: Seq[Attribute],
      nonNullAttrExprIds: Seq[ExprId]): Seq[Attribute] = {
    output.map { a =>
      if (a.nullable && nonNullAttrExprIds.contains(a.exprId)) {
        a.withNullability(false)
      } else {
        a
      }
    }
  }

  /**
   * Returns whether an expression is likely to be selective
   */
  def isLikelySelective(e: Expression): Boolean = e match {
    case InferredFilter(child, _) => isLikelySelective(child)
    case Not(expr) => isLikelySelective(expr)
    case And(l, r) => isLikelySelective(l) || isLikelySelective(r)
    case Or(l, r) => isLikelySelective(l) && isLikelySelective(r)
    case _: StringRegexExpression => true
    case _: BinaryComparison => true
    case _: In | _: InSet => true
    case _: StringPredicate => true
    case BinaryPredicate(_) => true
    case _: MultiLikeBase => true
    case _ => false
  }
}

@ExpressionDescription(
  usage = "_FUNC_ expr - Logical not.",
  arguments = """
    Arguments:
      * expr - The boolean expression to negate.
        An expression that evaluates to a boolean.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_ true;
       false
      > SELECT _FUNC_ false;
       true
      > SELECT _FUNC_ NULL;
       NULL
  """,
  since = "1.0.0",
  group = "predicate_funcs")
case class Not(child: Expression)
  extends UnaryExpression with Predicate with ImplicitCastInputTypes with NoThrow {
  override def nullIntolerant: Boolean = true

  override def contextIndependentFoldable: Boolean = child.contextIndependentFoldable

  override def toString: String = s"NOT $child"

  override def inputTypes: Seq[DataType] = Seq(BooleanType)

  final override val nodePatterns: Seq[TreePattern] = Seq(NOT)

  override lazy val canonicalized: Expression = {
    withNewChildren(Seq(child.canonicalized)) match {
      case Not(GreaterThan(l, r)) => LessThanOrEqual(l, r)
      case Not(LessThan(l, r)) => GreaterThanOrEqual(l, r)
      case Not(GreaterThanOrEqual(l, r)) => LessThan(l, r)
      case Not(LessThanOrEqual(l, r)) => GreaterThan(l, r)
      case other => other
    }
  }

  // +---------+-----------+
  // | CHILD   | NOT CHILD |
  // +---------+-----------+
  // | TRUE    | FALSE     |
  // | FALSE   | TRUE      |
  // | UNKNOWN | UNKNOWN   |
  // +---------+-----------+
  protected override def nullSafeEval(input: Any): Any = !input.asInstanceOf[Boolean]

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    defineCodeGen(ctx, ev, c => s"!($c)")
  }

  override def sql: String = s"(NOT ${child.sql})"

  override protected def withNewChildInternal(newChild: Expression): Not = copy(child = newChild)
}

/**
 * Evaluates to `true` if `values` are returned in `query`'s result set.
 */
case class InSubquery(values: Seq[Expression], query: ListQuery)
  extends Predicate with Unevaluable {

  @transient private lazy val value: Expression = if (values.length > 1) {
    CreateNamedStruct(values.zipWithIndex.flatMap {
      case (v: NamedExpression, _) => Seq(Literal(v.name), v)
      case (v, idx) => Seq(Literal(s"_$idx"), v)
    })
  } else {
    values.head
  }

  final override val nodePatterns: Seq[TreePattern] = Seq(IN_SUBQUERY)

  override def checkInputDataTypes(): TypeCheckResult = {
    if (values.length != query.numCols) {
      DataTypeMismatch(
        errorSubClass = "IN_SUBQUERY_LENGTH_MISMATCH",
        messageParameters = Map(
          "leftLength" -> values.length.toString,
          "rightLength" -> query.numCols.toString,
          "leftColumns" -> values.map(toSQLExpr(_)).mkString(", "),
          "rightColumns" -> query.childOutputs.map(toSQLExpr(_)).mkString(", ")
        )
      )
    } else if (!DataType.equalsStructurally(
      query.dataType, value.dataType, ignoreNullability = true)) {

      val mismatchedColumns = values.zip(query.childOutputs).flatMap {
        case (l, r) if l.dataType != r.dataType =>
          Seq(s"(${l.sql}:${l.dataType.catalogString}, ${r.sql}:${r.dataType.catalogString})")
        case _ => None
      }
      DataTypeMismatch(
        errorSubClass = "IN_SUBQUERY_DATA_TYPE_MISMATCH",
        messageParameters = Map(
          "mismatchedColumns" -> mismatchedColumns.mkString(", "),
          "leftType" -> values.map(left => toSQLType(left.dataType)).mkString(", "),
          "rightType" -> query.childOutputs.map(right => toSQLType(right.dataType)).mkString(", ")
        )
      )
    } else {
      TypeUtils.checkForOrderingExpr(value.dataType, prettyName)
    }
  }

  override def children: Seq[Expression] = values :+ query
  override def nullable: Boolean = {
    if (!SQLConf.get.getConf(SQLConf.LEGACY_IN_SUBQUERY_NULLABILITY)) {
      values.exists(_.nullable) || query.childOutputs.exists(_.nullable)
    } else {
      // Legacy (incorrect) behavior checked only the nullability of the left-hand side
      // (see SPARK-43413).
      values.exists(_.nullable)
    }
  }
  override def toString: String = s"$value IN ($query)"
  override def sql: String = s"(${value.sql} IN (${query.sql}))"

  override protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]): InSubquery =
    copy(values = newChildren.dropRight(1), query = newChildren.last.asInstanceOf[ListQuery])
}

case class UnresolvedInSubqueryPlanId(values: Seq[Expression], planId: Long)
  extends UnresolvedPlanId {

  override def withPlan(plan: LogicalPlan): Expression = {
    InSubquery(values, ListQuery(plan))
  }
}

/**
 * Evaluates to `true` if `list` contains `value`.
 */
// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = "expr1 _FUNC_(expr2, expr3, ...) - Returns true if `expr` equals to any valN.",
  arguments = """
    Arguments:
      * expr1, expr2, expr3, ... - the arguments must be same type.
  """,
  examples = """
    Examples:
      > SELECT 1 _FUNC_(1, 2, 3);
       true
      > SELECT 1 _FUNC_(2, 3, 4);
       false
      > SELECT named_struct('a', 1, 'b', 2) _FUNC_(named_struct('a', 1, 'b', 1), named_struct('a', 1, 'b', 3));
       false
      > SELECT named_struct('a', 1, 'b', 2) _FUNC_(named_struct('a', 1, 'b', 2), named_struct('a', 1, 'b', 3));
       true
  """,
  since = "1.0.0",
  group = "predicate_funcs")
// scalastyle:on line.size.limit
case class In(value: Expression, list: Seq[Expression]) extends Predicate with NoThrow {

  require(list != null, "list should not be null")

  def this(expressions: Seq[Expression]) = {
    this(expressions.head, expressions.tail)
  }

  override def checkInputDataTypes(): TypeCheckResult = {
    val mismatchOpt = list.find(l => !DataType.equalsStructurally(l.dataType, value.dataType,
      ignoreNullability = true))
    if (mismatchOpt.isDefined) {
      DataTypeMismatch(
        errorSubClass = "DATA_DIFF_TYPES",
        messageParameters = Map(
          "functionName" -> toSQLId(prettyName),
          "dataType" -> children.map(child => toSQLType(child.dataType)).mkString("[", ", ", "]")
        )
      )
    } else {
      TypeUtils.checkForOrderingExpr(value.dataType, prettyName)
    }
  }

  override def children: Seq[Expression] = value +: list
  lazy val inSetConvertible = list.forall(_.isInstanceOf[Literal])
  private lazy val ordering = TypeUtils.getInterpretedOrdering(value.dataType)

  override def nullable: Boolean = children.exists(_.nullable)
  override def foldable: Boolean = children.forall(_.foldable)
  override def contextIndependentFoldable: Boolean = children.forall(_.contextIndependentFoldable)

  final override val nodePatterns: Seq[TreePattern] = Seq(IN)
  private val legacyNullInEmptyBehavior =
    SQLConf.get.legacyNullInEmptyBehavior

  override lazy val canonicalized: Expression = {
    val basic = withNewChildren(children.map(_.canonicalized)).asInstanceOf[In]
    if (list.size > 1) {
      basic.copy(list = basic.list.sortBy(_.hashCode()))
    } else {
      basic
    }
  }

  override def simpleString(maxFields: Int): String =
    s"$value IN ${truncatedString(list, "(", ",", ")", maxFields)}"

  override def toString: String = simpleString(Int.MaxValue)

  override def eval(input: InternalRow): Any = {
    if (list.isEmpty && !legacyNullInEmptyBehavior) {
      // IN (empty list) is always false under current behavior.
      // Under legacy behavior it's null if the left side is null, otherwise false (SPARK-44550).
      false
    } else {
      val evaluatedValue = value.eval(input)
      if (evaluatedValue == null) {
        null
      } else {
        var hasNull = false
        list.foreach { e =>
          val v = e.eval(input)
          if (v == null) {
            hasNull = true
          } else if (ordering.equiv(v, evaluatedValue)) {
            return true
          }
        }
        if (hasNull) {
          null
        } else {
          false
        }
      }
    }
  }

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    if (list.isEmpty && !legacyNullInEmptyBehavior) {
      // IN (empty list) is always false under current behavior.
      // Under legacy behavior it's null if the left side is null, otherwise false (SPARK-44550).
      ev.copy(code =
        code"""
              |final boolean ${ev.isNull} = false;
              |final boolean ${ev.value} = false;
       """.stripMargin)
    } else {
      val javaDataType = CodeGenerator.javaType(value.dataType)
      val valueGen = value.genCode(ctx)
      val listGen = list.map(_.genCode(ctx))
      // inTmpResult has 3 possible values:
      // -1 means no matches found and there is at least one value in the list evaluated to null
      val HAS_NULL = -1
      // 0 means no matches found and all values in the list are not null
      val NOT_MATCHED = 0
      // 1 means one value in the list is matched
      val MATCHED = 1
      val tmpResult = ctx.freshName("inTmpResult")
      val valueArg = ctx.freshName("valueArg")
      // All the blocks are meant to be inside a do { ... } while (false); loop.
      // The evaluation of variables can be stopped when we find a matching value.
      val listCode = listGen.map(x =>
        s"""
           |${x.code}
           |if (${x.isNull}) {
           |  $tmpResult = $HAS_NULL; // ${ev.isNull} = true;
           |} else if (${ctx.genEqual(value.dataType, valueArg, x.value)}) {
           |  $tmpResult = $MATCHED; // ${ev.isNull} = false; ${ev.value} = true;
           |  continue;
           |}
         """.stripMargin)

      val codes = ctx.splitExpressionsWithCurrentInputs(
        expressions = listCode,
        funcName = "valueIn",
        extraArguments = (javaDataType, valueArg) :: (CodeGenerator.JAVA_BYTE, tmpResult) :: Nil,
        returnType = CodeGenerator.JAVA_BYTE,
        makeSplitFunction = body =>
          s"""
             |do {
             |  $body
             |} while (false);
             |return $tmpResult;
           """.stripMargin,
        foldFunctions = _.map { funcCall =>
          s"""
             |$tmpResult = $funcCall;
             |if ($tmpResult == $MATCHED) {
             |  continue;
             |}
           """.stripMargin
        }.mkString("\n"))

      ev.copy(code =
        code"""
           |${valueGen.code}
           |byte $tmpResult = $HAS_NULL;
           |if (!${valueGen.isNull}) {
           |  $tmpResult = $NOT_MATCHED;
           |  $javaDataType $valueArg = ${valueGen.value};
           |  do {
           |    $codes
           |  } while (false);
           |}
           |final boolean ${ev.isNull} = ($tmpResult == $HAS_NULL);
           |final boolean ${ev.value} = ($tmpResult == $MATCHED);
         """.stripMargin)
    }
  }

  override def sql: String = {
    val valueSQL = value.sql
    val listSQL = list.map(_.sql).mkString(", ")
    s"($valueSQL IN ($listSQL))"
  }

  override protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]): In =
    copy(value = newChildren.head, list = newChildren.tail)
}

/**
 * Optimized version of In clause, when all filter values of In clause are
 * static.
 */
case class InSet(child: Expression, hset: Set[Any])
  extends UnaryExpression with Predicate with NoThrow {

  require(hset != null, "hset could not be null")

  override def contextIndependentFoldable: Boolean = child.contextIndependentFoldable

  override def simpleString(maxFields: Int): String = {
    if (!child.resolved) {
      return s"$child INSET (values with unresolved data types)"
    }
    if (hset.size <= maxFields) {
      val listString = hset.toSeq
        .map(elem => Literal(elem, child.dataType).toString)
        // Sort elements for deterministic behaviours
        .sorted
        .mkString(", ")
      s"$child INSET $listString"
    } else {
      // Skip sorting if there are many elements. Do not use truncatedString because we would have
      // to convert elements we do not print to Literals.
      val listString = hset.take(maxFields).toSeq
        .map(elem => Literal(elem, child.dataType).toString)
        .mkString(", ")
      s"$child INSET $listString, ... ${hset.size - maxFields} more fields"
    }
  }

  override def toString: String = simpleString(Int.MaxValue)

  @transient private[this] lazy val hasNull: Boolean = hset.contains(null)
  @transient private[this] lazy val isNaN: Any => Boolean = child.dataType match {
    case DoubleType => (value: Any) => java.lang.Double.isNaN(value.asInstanceOf[java.lang.Double])
    case FloatType => (value: Any) => java.lang.Float.isNaN(value.asInstanceOf[java.lang.Float])
    case _ => (_: Any) => false
  }
  @transient private[this] lazy val hasNaN = child.dataType match {
    case DoubleType | FloatType => set.exists(isNaN)
    case _ => false
  }


  override def nullable: Boolean = child.nullable || hasNull

  final override val nodePatterns: Seq[TreePattern] = Seq(INSET)
  private val legacyNullInEmptyBehavior =
    SQLConf.get.legacyNullInEmptyBehavior

  override def eval(input: InternalRow): Any = {
    if (hset.isEmpty && !legacyNullInEmptyBehavior) {
      // IN (empty list) is always false under current behavior.
      // Under legacy behavior it's null if the left side is null, otherwise false (SPARK-44550).
      false
    } else {
      val value = child.eval(input)
      if (value == null) {
        null
      } else if (set.contains(value)) {
        true
      } else if (isNaN(value)) {
        hasNaN
      } else if (hasNull) {
        null
      } else {
        false
      }
    }
  }

  @transient lazy val set: Set[Any] = child.dataType match {
    case st: StringType if !st.isUTF8BinaryCollation =>
      new InSet.CollationAwareSet(
        hset.asInstanceOf[Set[UTF8String]], st.collationId).asInstanceOf[Set[Any]]
    case t: AtomicType if TypeUtils.typeWithProperEquals(t) => hset
    case _: NullType => hset
    case _ =>
      // for structs use interpreted ordering to be able to compare UnsafeRows with non-UnsafeRows
      TreeSet.empty(TypeUtils.getInterpretedOrdering(child.dataType)) ++ (hset - null)
  }

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    if (hset.isEmpty && !legacyNullInEmptyBehavior) {
      // IN (empty list) is always false under current behavior.
      // Under legacy behavior it's null if the left side is null, otherwise false (SPARK-44550).
      ev.copy(code =
        code"""
        ${CodeGenerator.JAVA_BOOLEAN} ${ev.value} = false;
        ${CodeGenerator.JAVA_BOOLEAN} ${ev.isNull} = false;
        """
      )
    } else if (canBeComputedUsingSwitch && hset.size <= SQLConf.get.optimizerInSetSwitchThreshold) {
      genCodeWithSwitch(ctx, ev)
    } else {
      genCodeWithSet(ctx, ev)
    }
  }

  private def canBeComputedUsingSwitch: Boolean = child.dataType match {
    case ByteType | ShortType | IntegerType | DateType => true
    case _ => false
  }

  private def genCodeWithSet(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    nullSafeCodeGen(ctx, ev, c => {
      val setTerm = ctx.addReferenceObj("set", set)

      val setIsNull = if (hasNull) {
        s"${ev.isNull} = !${ev.value};"
      } else {
        ""
      }

      val isNaNCode = child.dataType match {
        case DoubleType => Some((v: Any) => s"java.lang.Double.isNaN($v)")
        case FloatType => Some((v: Any) => s"java.lang.Float.isNaN($v)")
        case _ => None
      }

      if (hasNaN && isNaNCode.isDefined) {
        s"""
           |if ($setTerm.contains($c)) {
           |  ${ev.value} = true;
           |} else if (${isNaNCode.get(c)}) {
           |  ${ev.value} = true;
           |}
           |$setIsNull
         """.stripMargin
      } else {
        s"""
           |${ev.value} = $setTerm.contains($c);
           |$setIsNull
         """.stripMargin
      }
    })
  }

  // spark.sql.optimizer.inSetSwitchThreshold has an appropriate upper limit,
  // so the code size should not exceed 64KB
  private def genCodeWithSwitch(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val caseValuesGen = hset.filter(_ != null).map(Literal(_).genCode(ctx))
    val valueGen = child.genCode(ctx)

    val caseBranches = caseValuesGen.map(literal =>
      code"""
        case ${literal.value}:
          ${ev.value} = true;
          break;
       """)

    val switchCode = if (caseBranches.nonEmpty) {
      code"""
        switch (${valueGen.value}) {
          ${caseBranches.mkString("\n")}
          default:
            ${ev.isNull} = $hasNull;
        }
       """
    } else {
      s"${ev.isNull} = $hasNull;"
    }

    ev.copy(code =
      code"""
        ${valueGen.code}
        ${CodeGenerator.JAVA_BOOLEAN} ${ev.isNull} = ${valueGen.isNull};
        ${CodeGenerator.JAVA_BOOLEAN} ${ev.value} = false;
        if (!${valueGen.isNull}) {
          $switchCode
        }
       """)
  }

  override def sql: String = {
    val valueSQL = child.sql
    val listSQL = hset.toSeq
      .map(elem => Literal(elem, child.dataType).sql)
      // Sort elements for deterministic behaviours
      .sorted
      .mkString(", ")
    s"($valueSQL IN ($listSQL))"
  }

  override protected def withNewChildInternal(newChild: Expression): InSet = copy(child = newChild)
}

object InSet {
  class CollationAwareSet(inputSet: Set[UTF8String], collationId: Int)
    extends immutable.Set[UTF8String] with Serializable {
    private val keySet: Set[UTF8String] = inputSet.map { s =>
      if (s == null) null
      else CollationFactory.getCollationKey(s, collationId)
    }
    override def incl(elem: UTF8String): CollationAwareSet =
      throw SparkUnsupportedOperationException()
    override def excl(elem: UTF8String): CollationAwareSet =
      throw SparkUnsupportedOperationException()
    override def iterator: Iterator[UTF8String] = throw SparkUnsupportedOperationException()
    override def contains(elem: UTF8String): Boolean = {
      assert(elem != null, "InSet guarantees non-null input")
      val elemKey = CollationFactory.getCollationKey(elem, collationId)
      keySet.contains(elemKey)
    }
  }
}

@ExpressionDescription(
  usage = "expr1 _FUNC_ expr2 - Logical AND.",
  arguments = """
    Arguments:
      * expr1 - The first boolean operand.
        An expression that evaluates to a boolean.
      * expr2 - The second boolean operand.
        An expression that evaluates to a boolean.
  """,
  examples = """
    Examples:
      > SELECT true _FUNC_ true;
       true
      > SELECT true _FUNC_ false;
       false
      > SELECT true _FUNC_ NULL;
       NULL
      > SELECT false _FUNC_ NULL;
       false
  """,
  since = "1.0.0",
  group = "predicate_funcs")
case class And(left: Expression, right: Expression) extends BinaryOperator with Predicate
  with CommutativeExpression with NoThrow {

  override def inputType: AbstractDataType = BooleanType

  override def symbol: String = "&&"

  override def sqlOperator: String = "AND"

  final override val nodePatterns: Seq[TreePattern] = Seq(AND)

  // +---------+---------+---------+---------+
  // | AND     | TRUE    | FALSE   | UNKNOWN |
  // +---------+---------+---------+---------+
  // | TRUE    | TRUE    | FALSE   | UNKNOWN |
  // | FALSE   | FALSE   | FALSE   | FALSE   |
  // | UNKNOWN | UNKNOWN | FALSE   | UNKNOWN |
  // +---------+---------+---------+---------+
  override def eval(input: InternalRow): Any = {
    val input1 = left.eval(input)
    if (input1 == false) {
       false
    } else {
      val input2 = right.eval(input)
      if (input2 == false) {
        false
      } else {
        if (input1 != null && input2 != null) {
          true
        } else {
          null
        }
      }
    }
  }

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val eval1 = left.genCode(ctx)
    val eval2 = right.genCode(ctx)

    // The result should be `false`, if any of them is `false` whenever the other is null or not.
    if (!left.nullable && !right.nullable) {
      ev.copy(code = code"""
        ${eval1.code}
        boolean ${ev.value} = false;

        if (${eval1.value}) {
          ${eval2.code}
          ${ev.value} = ${eval2.value};
        }""", isNull = FalseLiteral)
    } else {
      ev.copy(code = code"""
        ${eval1.code}
        boolean ${ev.isNull} = false;
        boolean ${ev.value} = false;

        if (!${eval1.isNull} && !${eval1.value}) {
        } else {
          ${eval2.code}
          if (!${eval2.isNull} && !${eval2.value}) {
          } else if (!${eval1.isNull} && !${eval2.isNull}) {
            ${ev.value} = true;
          } else {
            ${ev.isNull} = true;
          }
        }
      """)
    }
  }

  override protected def withNewChildrenInternal(newLeft: Expression, newRight: Expression): And =
    copy(left = newLeft, right = newRight)

  override lazy val canonicalized: Expression = {
    buildCanonicalizedPlan(
      { case And(l, r) => Seq(l, r) },
      { case (l: Expression, r: Expression) => And(l, r)}
    )
  }
}

@ExpressionDescription(
  usage = "expr1 _FUNC_ expr2 - Logical OR.",
  arguments = """
    Arguments:
      * expr1 - The left boolean operand of the logical OR.
        An expression that evaluates to a boolean.
      * expr2 - The right boolean operand of the logical OR.
        An expression that evaluates to a boolean.
  """,
  examples = """
    Examples:
      > SELECT true _FUNC_ false;
       true
      > SELECT false _FUNC_ false;
       false
      > SELECT true _FUNC_ NULL;
       true
      > SELECT false _FUNC_ NULL;
       NULL
  """,
  since = "1.0.0",
  group = "predicate_funcs")
case class Or(left: Expression, right: Expression) extends BinaryOperator with Predicate
  with CommutativeExpression with NoThrow {

  override def inputType: AbstractDataType = BooleanType

  override def symbol: String = "||"

  override def sqlOperator: String = "OR"

  final override val nodePatterns: Seq[TreePattern] = Seq(OR)

  // +---------+---------+---------+---------+
  // | OR      | TRUE    | FALSE   | UNKNOWN |
  // +---------+---------+---------+---------+
  // | TRUE    | TRUE    | TRUE    | TRUE    |
  // | FALSE   | TRUE    | FALSE   | UNKNOWN |
  // | UNKNOWN | TRUE    | UNKNOWN | UNKNOWN |
  // +---------+---------+---------+---------+
  override def eval(input: InternalRow): Any = {
    val input1 = left.eval(input)
    if (input1 == true) {
      true
    } else {
      val input2 = right.eval(input)
      if (input2 == true) {
        true
      } else {
        if (input1 != null && input2 != null) {
          false
        } else {
          null
        }
      }
    }
  }

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val eval1 = left.genCode(ctx)
    val eval2 = right.genCode(ctx)

    // The result should be `true`, if any of them is `true` whenever the other is null or not.
    if (!left.nullable && !right.nullable) {
      ev.isNull = FalseLiteral
      ev.copy(code = code"""
        ${eval1.code}
        boolean ${ev.value} = true;

        if (!${eval1.value}) {
          ${eval2.code}
          ${ev.value} = ${eval2.value};
        }""", isNull = FalseLiteral)
    } else {
      ev.copy(code = code"""
        ${eval1.code}
        boolean ${ev.isNull} = false;
        boolean ${ev.value} = true;

        if (!${eval1.isNull} && ${eval1.value}) {
        } else {
          ${eval2.code}
          if (!${eval2.isNull} && ${eval2.value}) {
          } else if (!${eval1.isNull} && !${eval2.isNull}) {
            ${ev.value} = false;
          } else {
            ${ev.isNull} = true;
          }
        }
      """)
    }
  }

  override protected def withNewChildrenInternal(newLeft: Expression, newRight: Expression): Or =
    copy(left = newLeft, right = newRight)

  override lazy val canonicalized: Expression = {
    buildCanonicalizedPlan(
      { case Or(l, r) => Seq(l, r) },
      { case (l: Expression, r: Expression) => Or(l, r)}
    )
  }
}


abstract class BinaryComparison extends BinaryOperator with Predicate {

  // Note that we need to give a superset of allowable input types since orderable types are not
  // finitely enumerable. The allowable types are checked below by checkInputDataTypes.
  override def inputType: AbstractDataType = AnyDataType

  // For value comparison, the struct field name and nullability does not matter.
  // For OBJECT, attribute names must match in order, while attribute nullability does not matter,
  // also when the OBJECT is nested in an ARRAY or STRUCT.
  protected override def sameType(left: DataType, right: DataType): Boolean = (left, right) match {
    case (SqlObjectType(lFields), SqlObjectType(rFields)) =>
      lFields.length == rFields.length &&
        lFields.zip(rFields).forall { case (l, r) =>
          l.name == r.name && sameType(l.dataType, r.dataType)
        }
    case (ArrayType(lElement, _), ArrayType(rElement, _)) =>
      sameType(lElement, rElement)
    case (StructType(lFields), StructType(rFields)) =>
      lFields.length == rFields.length &&
        lFields.zip(rFields).forall { case (l, r) => sameType(l.dataType, r.dataType) }
    case _ =>
      DataType.equalsStructurally(left, right, ignoreNullability = true)
  }

  final override val nodePatterns: Seq[TreePattern] = Seq(BINARY_COMPARISON)

  override lazy val canonicalized: Expression = {
    withNewChildren(children.map(_.canonicalized)) match {
      case EqualTo(l, r) if l.hashCode() > r.hashCode() => EqualTo(r, l)
      case EqualNullSafe(l, r) if l.hashCode() > r.hashCode() => EqualNullSafe(r, l)

      case GreaterThan(l, r) if l.hashCode() > r.hashCode() => LessThan(r, l)
      case LessThan(l, r) if l.hashCode() > r.hashCode() => GreaterThan(r, l)

      case GreaterThanOrEqual(l, r) if l.hashCode() > r.hashCode() => LessThanOrEqual(r, l)
      case LessThanOrEqual(l, r) if l.hashCode() > r.hashCode() => GreaterThanOrEqual(r, l)

      case other => other
    }
  }

  override def checkInputDataTypes(): TypeCheckResult = super.checkInputDataTypes() match {
    case TypeCheckResult.TypeCheckSuccess =>
      TypeUtils.checkForOrderingExpr(left.dataType, symbol)
    case failure => failure
  }

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    if (CodeGenerator.isPrimitiveType(left.dataType)
        && left.dataType != BooleanType // java boolean doesn't support > or < operator
        && left.dataType != FloatType
        && left.dataType != DoubleType) {
      // faster version
      defineCodeGen(ctx, ev, (c1, c2) => s"$c1 $symbol $c2")
    } else {
      defineCodeGen(ctx, ev, (c1, c2) => s"${ctx.genComp(left.dataType, c1, c2)} $symbol 0")
    }
  }

  protected lazy val ordering: Ordering[Any] = TypeUtils.getInterpretedOrdering(left.dataType)
}


object BinaryComparison {
  def unapply(e: BinaryComparison): Option[(Expression, Expression)] = Some((e.left, e.right))
}


/** An extractor that matches both standard 3VL equality and null-safe equality. */
object Equality {
  def unapply(e: BinaryComparison): Option[(Expression, Expression)] = e match {
    case EqualTo(l, r) => Some((l, r))
    case EqualNullSafe(l, r) => Some((l, r))
    case _ => None
  }
}

/** Matches a `<`/`<=`/`>`/`>=` comparison; see `unapply` for the exact normalization. */
object RangePredicate {
  /**
   * Normalizes `<`, `<=`, `>`, `>=` to `(low.dataType, low, high, strict)`, with
   * `>` and `>=` reordered so the lower bound leads. Inclusivity stays on the
   * original predicate, which execution evaluates as-is; a strict predicate
   * also selects the exclusive point-index bound.
   */
  def unapply(expression: Expression): Option[(DataType, Expression, Expression, Boolean)] = {
    expression match {
      case LessThan(low, high) => Some((low.dataType, low, high, true))
      case LessThanOrEqual(low, high) => Some((low.dataType, low, high, false))
      case GreaterThan(high, low) => Some((low.dataType, low, high, true))
      case GreaterThanOrEqual(high, low) => Some((low.dataType, low, high, false))
      case _ => None
    }
  }
}

// TODO: although map type is not orderable, technically map type should be able to be used
// in equality comparison
@ExpressionDescription(
  usage = "expr1 _FUNC_ expr2 - Returns true if `expr1` equals `expr2`, or false otherwise.",
  arguments = """
    Arguments:
      * expr1, expr2 - the two expressions must be same type or can be casted to a common type,
          and must be a type that can be used in equality comparison. Map type is not supported.
          For complex types such array/struct, the data types of fields must be orderable.
        An expression of any orderable type.
  """,
  examples = """
    Examples:
      > SELECT 2 _FUNC_ 2;
       true
      > SELECT 1 _FUNC_ '1';
       true
      > SELECT true _FUNC_ NULL;
       NULL
      > SELECT NULL _FUNC_ NULL;
       NULL
  """,
  since = "1.0.0",
  group = "predicate_funcs")
case class EqualTo(left: Expression, right: Expression)
    extends BinaryComparison with NoThrow {
  override def nullIntolerant: Boolean = true
  override def symbol: String = "="

  // +---------+---------+---------+---------+
  // | =       | TRUE    | FALSE   | UNKNOWN |
  // +---------+---------+---------+---------+
  // | TRUE    | TRUE    | FALSE   | UNKNOWN |
  // | FALSE   | FALSE   | TRUE    | UNKNOWN |
  // | UNKNOWN | UNKNOWN | UNKNOWN | UNKNOWN |
  // +---------+---------+---------+---------+
  protected override def nullSafeEval(left: Any, right: Any): Any = ordering.equiv(left, right)

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    defineCodeGen(ctx, ev, (c1, c2) => ctx.genEqual(left.dataType, c1, c2))
  }

  override protected def withNewChildrenInternal(
    newLeft: Expression, newRight: Expression): EqualTo = copy(left = newLeft, right = newRight)
}

// TODO: although map type is not orderable, technically map type should be able to be used
// in equality comparison
@ExpressionDescription(
  usage = """
    expr1 _FUNC_ expr2 - Returns same result as the EQUAL(=) operator for non-null operands,
      but returns true if both are null, false if one of the them is null.
  """,
  arguments = """
    Arguments:
      * expr1, expr2 - the two expressions must be same type or can be casted to a common type,
          and must be a type that can be used in equality comparison. Map type is not supported.
          For complex types such array/struct, the data types of fields must be orderable.
        An expression of any orderable type.
  """,
  examples = """
    Examples:
      > SELECT 2 _FUNC_ 2;
       true
      > SELECT 1 _FUNC_ '1';
       true
      > SELECT true _FUNC_ NULL;
       false
      > SELECT NULL _FUNC_ NULL;
       true
  """,
  since = "1.1.0",
  group = "predicate_funcs")
case class EqualNullSafe(left: Expression, right: Expression)
    extends BinaryComparison with NoThrow {

  override def symbol: String = "<=>"

  override def nullable: Boolean = false

  // +---------+---------+---------+---------+
  // | <=>     | TRUE    | FALSE   | UNKNOWN |
  // +---------+---------+---------+---------+
  // | TRUE    | TRUE    | FALSE   | FALSE   |
  // | FALSE   | FALSE   | TRUE    | FALSE   |
  // | UNKNOWN | FALSE   | FALSE   | TRUE    |
  // +---------+---------+---------+---------+
  override def eval(input: InternalRow): Any = {
    val input1 = left.eval(input)
    val input2 = right.eval(input)
    if (input1 == null && input2 == null) {
      true
    } else if (input1 == null || input2 == null) {
      false
    } else {
      ordering.equiv(input1, input2)
    }
  }

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val eval1 = left.genCode(ctx)
    val eval2 = right.genCode(ctx)
    val equalCode = ctx.genEqual(left.dataType, eval1.value, eval2.value)
    ev.copy(code = eval1.code + eval2.code + code"""
        boolean ${ev.value} = (${eval1.isNull} && ${eval2.isNull}) ||
           (!${eval1.isNull} && !${eval2.isNull} && $equalCode);""", isNull = FalseLiteral)
  }

  override protected def withNewChildrenInternal(
      newLeft: Expression, newRight: Expression): EqualNullSafe =
    copy(left = newLeft, right = newRight)
}

@ExpressionDescription(
  usage = """
    _FUNC_(expr1, expr2) - Returns same result as the EQUAL(=) operator for non-null operands,
      but returns true if both are null, false if one of the them is null.
  """,
  arguments = """
    Arguments:
      * expr1, expr2 - the two expressions must be same type or can be casted to a common type,
          and must be a type that can be used in equality comparison. Map type is not supported.
          For complex types such array/struct, the data types of fields must be orderable.
        An expression of any orderable type.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(3, 3);
       true
      > SELECT _FUNC_(1, '11');
       false
      > SELECT _FUNC_(true, NULL);
       false
      > SELECT _FUNC_(NULL, 'abc');
       false
      > SELECT _FUNC_(NULL, NULL);
       true
  """,
  since = "3.4.0",
  group = "predicate_funcs")
case class EqualNull(left: Expression, right: Expression, replacement: Expression)
    extends RuntimeReplaceable with InheritAnalysisRules {
  def this(left: Expression, right: Expression) = this(left, right, EqualNullSafe(left, right))

  override def prettyName: String = "equal_null"

  override def parameters: Seq[Expression] = Seq(left, right)

  override protected def withNewChildInternal(newChild: Expression): EqualNull =
    this.copy(replacement = newChild)
}

/**
 * A comparison, IN, IN subquery or map_contains_key of decimals that type coercion rewrote to
 * compare exactly, because their common type would round an operand (see
 * `DecimalPrecisionTypeCoercion`). It keeps the `original` expression for its SQL form, so that
 * the rewrite does not change the name of an unaliased column, and shows the rewrite in plans.
 */
case class ExactDecimalComparison(original: Expression, replacement: Expression)
    extends RuntimeReplaceable with InheritAnalysisRules {

  override def parameters: Seq[Expression] = original.children

  // A comparison of constants stays a constant, as analysis checks such as LIMIT require one.
  override def foldable: Boolean = replacement.foldable

  override def makeSQLString(childrenSQL: Seq[String]): String = original match {
    // As `InSubquery.sql`, which cannot take the query's SQL in place of the query.
    case _: InSubquery => s"(${childrenSQL.head} IN (${childrenSQL.last}))"
    case _ =>
      val prettyChildren = original.children.zip(childrenSQL).map {
        case (child, sql) => PrettyAttribute(sql, child.dataType)
      }
      original.withNewChildren(prettyChildren).sql
  }

  override def toString: String = replacement.toString

  override protected def withNewChildInternal(newChild: Expression): ExactDecimalComparison =
    copy(replacement = newChild)
}

@ExpressionDescription(
  usage = "expr1 _FUNC_ expr2 - Returns true if `expr1` is less than `expr2`.",
  arguments = """
    Arguments:
      * expr1, expr2 - the two expressions must be same type or can be casted to a common type,
          and must be a type that can be ordered. For example, map type is not orderable, so it
          is not supported. For complex types such array/struct, the data types of fields must
          be orderable.
        An expression of any orderable type.
  """,
  examples = """
    Examples:
      > SELECT 1 _FUNC_ 2;
       true
      > SELECT 1.1 _FUNC_ '1';
       false
      > SELECT to_date('2009-07-30 04:17:52') _FUNC_ to_date('2009-07-30 04:17:52');
       false
      > SELECT to_date('2009-07-30 04:17:52') _FUNC_ to_date('2009-08-01 04:17:52');
       true
      > SELECT 1 _FUNC_ NULL;
       NULL
  """,
  since = "1.0.0",
  group = "predicate_funcs")
case class LessThan(left: Expression, right: Expression)
    extends BinaryComparison with NoThrow {
  override def nullIntolerant: Boolean = true
  override def symbol: String = "<"

  protected override def nullSafeEval(input1: Any, input2: Any): Any = ordering.lt(input1, input2)

  override protected def withNewChildrenInternal(
    newLeft: Expression, newRight: Expression): Expression = copy(left = newLeft, right = newRight)
}

@ExpressionDescription(
  usage = "expr1 _FUNC_ expr2 - Returns true if `expr1` is less than or equal to `expr2`.",
  arguments = """
    Arguments:
      * expr1, expr2 - the two expressions must be same type or can be casted to a common type,
          and must be a type that can be ordered. For example, map type is not orderable, so it
          is not supported. For complex types such array/struct, the data types of fields must
          be orderable.
        An expression of any orderable type.
  """,
  examples = """
    Examples:
      > SELECT 2 _FUNC_ 2;
       true
      > SELECT 1.0 _FUNC_ '1';
       true
      > SELECT to_date('2009-07-30 04:17:52') _FUNC_ to_date('2009-07-30 04:17:52');
       true
      > SELECT to_date('2009-07-30 04:17:52') _FUNC_ to_date('2009-08-01 04:17:52');
       true
      > SELECT 1 _FUNC_ NULL;
       NULL
  """,
  since = "1.0.0",
  group = "predicate_funcs")
case class LessThanOrEqual(left: Expression, right: Expression)
    extends BinaryComparison with NoThrow {
  override def nullIntolerant: Boolean = true
  override def symbol: String = "<="

  protected override def nullSafeEval(input1: Any, input2: Any): Any = ordering.lteq(input1, input2)

  override protected def withNewChildrenInternal(
    newLeft: Expression, newRight: Expression): Expression = copy(left = newLeft, right = newRight)
}

@ExpressionDescription(
  usage = "expr1 _FUNC_ expr2 - Returns true if `expr1` is greater than `expr2`.",
  arguments = """
    Arguments:
      * expr1, expr2 - the two expressions must be same type or can be casted to a common type,
          and must be a type that can be ordered. For example, map type is not orderable, so it
          is not supported. For complex types such array/struct, the data types of fields must
          be orderable.
        An expression of any orderable type.
  """,
  examples = """
    Examples:
      > SELECT 2 _FUNC_ 1;
       true
      > SELECT 2 _FUNC_ 1.1;
       true
      > SELECT to_date('2009-07-30 04:17:52') _FUNC_ to_date('2009-07-30 04:17:52');
       false
      > SELECT to_date('2009-07-30 04:17:52') _FUNC_ to_date('2009-08-01 04:17:52');
       false
      > SELECT 1 _FUNC_ NULL;
       NULL
  """,
  since = "1.0.0",
  group = "predicate_funcs")
case class GreaterThan(left: Expression, right: Expression)
    extends BinaryComparison with NoThrow {
  override def nullIntolerant: Boolean = true

  override def symbol: String = ">"

  protected override def nullSafeEval(input1: Any, input2: Any): Any = ordering.gt(input1, input2)

  override protected def withNewChildrenInternal(
    newLeft: Expression, newRight: Expression): Expression = copy(left = newLeft, right = newRight)
}

@ExpressionDescription(
  usage = "expr1 _FUNC_ expr2 - Returns true if `expr1` is greater than or equal to `expr2`.",
  arguments = """
    Arguments:
      * expr1, expr2 - the two expressions must be same type or can be casted to a common type,
          and must be a type that can be ordered. For example, map type is not orderable, so it
          is not supported. For complex types such array/struct, the data types of fields must
          be orderable.
        An expression of any orderable type.
  """,
  examples = """
    Examples:
      > SELECT 2 _FUNC_ 1;
       true
      > SELECT 2.0 _FUNC_ '2.1';
       false
      > SELECT to_date('2009-07-30 04:17:52') _FUNC_ to_date('2009-07-30 04:17:52');
       true
      > SELECT to_date('2009-07-30 04:17:52') _FUNC_ to_date('2009-08-01 04:17:52');
       false
      > SELECT 1 _FUNC_ NULL;
       NULL
  """,
  since = "1.0.0",
  group = "predicate_funcs")
case class GreaterThanOrEqual(left: Expression, right: Expression)
    extends BinaryComparison with NoThrow {
  override def nullIntolerant: Boolean = true

  override def symbol: String = ">="

  protected override def nullSafeEval(input1: Any, input2: Any): Any = ordering.gteq(input1, input2)

  override protected def withNewChildrenInternal(
      newLeft: Expression, newRight: Expression): GreaterThanOrEqual =
    copy(left = newLeft, right = newRight)
}

/**
 * IS UNKNOWN and IS NOT UNKNOWN are the same as IS NULL and IS NOT NULL, respectively,
 * except that the input expression must be of a boolean type.
 */
object IsUnknown {
  def apply(child: Expression): Predicate = {
    new IsNull(child) with ExpectsInputTypes {
      override def inputTypes: Seq[DataType] = Seq(BooleanType)
      override def sql: String = s"(${this.child.sql} IS UNKNOWN)"
    }
  }
}

object IsNotUnknown {
  def apply(child: Expression): Predicate = {
    new IsNotNull(child) with ExpectsInputTypes {
      override def inputTypes: Seq[DataType] = Seq(BooleanType)
      override def sql: String = s"(${this.child.sql} IS NOT UNKNOWN)"
    }
  }
}
