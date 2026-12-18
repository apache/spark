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

package org.apache.spark.sql.catalyst.plans.logical

import scala.annotation.tailrec
import scala.collection.mutable
import scala.util.control.NonFatal

import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.trees.TreeNodeTag
import org.apache.spark.sql.catalyst.trees.TreePattern.INFERRED_FILTER
import org.apache.spark.sql.catalyst.util.UnsafeRowUtils.isBinaryStable
import org.apache.spark.sql.internal.connector.InferredFilter
import org.apache.spark.sql.types.DataType


trait QueryPlanConstraints extends ConstraintHelper { self: LogicalPlan =>

  /**
   * An [[ExpressionSet]] that contains invariants about the rows output by this operator. For
   * example, if this set contains the expression `a = 2` then that expression is guaranteed to
   * evaluate to `true` for all rows produced.
   */
  lazy val constraints: ExpressionSet = {
    if (conf.constraintPropagationEnabled) {
      validConstraints
        .union(inferAdditionalConstraints(validConstraints))
        .union(inferConstraintsFromLiteralBindings(validConstraints))
        .union(constructIsNotNullConstraints(validConstraints, output))
        .filter { c =>
          c.references.nonEmpty && c.references.subsetOf(outputSet) && c.deterministic
        }
    } else {
      ExpressionSet()
    }
  }

  /**
   * This method can be overridden by any child class of QueryPlan to specify a set of constraints
   * based on the given operator's constraint propagation logic. These constraints are then
   * canonicalized and filtered automatically to contain only those attributes that appear in the
   * [[outputSet]].
   *
   * See [[Expression#canonicalized]] for more details.
   */
  protected lazy val validConstraints: ExpressionSet = ExpressionSet()
}

/**
 * Marks on the constraints that [[ConstraintHelper]] infers by substitution, which
 * `InferFiltersFromConstraints` reads under spark.sql.optimizer.inferFailableFiltersFromConstraints
 * to leave out a filter that may not hold on every row the query keeps. A substitution replaces
 * an expression with one that is equal to it, but two equal FLOAT or DOUBLE values can differ in
 * the sign of a zero (-0.0 = 0.0), which some operators tell apart, e.g. `CAST(d AS STRING)`.
 *
 * The marks are on the constraint that a substitution changed, and a constraint inferred from a
 * marked one keeps them, as a rewrite of an expression keeps its tags. They are best effort: a
 * rule that builds a constraint from parts of a marked one can lose them, and an unmarked
 * constraint is added as a filter as Spark 4.3 added it. A rewrite can also copy a mark onto a
 * part that the marked constraint shares with the plan, e.g. `y > 1.0` that
 * [[BooleanSimplification]] gives for `FALSE OR y > 1.0`, which then counts as marked and gives
 * fewer filters.
 */
private[catalyst] object ConstraintHelper {
  /**
   * On a constraint inferred by substituting a value that may be only equal to the one it
   * replaces: an attribute through an equality of two attributes of a type with a FLOAT or
   * DOUBLE in it, e.g. `a = b` for DOUBLE `a` and `b`, or a literal of such a type that is not a
   * scalar zero, e.g. `array(0.0D)`, which equals `array(-0.0D)`. A scalar zero gets
   * [[SIGNED_ZERO_BINDINGS]] instead, and a scalar non-zero literal no mark, as a value equal to
   * it is the same value. Also on a constraint of the child of an aggregate over a grouping key
   * of such a type (see [[markNormalizedKeys]]).
   */
  val INEXACT_SUBSTITUTION = TreeNodeTag[Unit]("INEXACT_SUBSTITUTION")

  /**
   * On a constraint inferred by substituting a scalar FLOAT or DOUBLE zero for an attribute bound
   * to it, e.g. `CAST(0.0D AS STRING) = '0.0'` from `CAST(d AS STRING) = '0.0' AND d = 0.0D`: the
   * ids of those attributes. The zeros it substituted carry [[SIGNED_ZERO_LITERAL]]. Such a
   * constraint has the same value for a zero of either sign if it simplifies to the same
   * expression for both (see [[zeroSignVariants]]).
   */
  val SIGNED_ZERO_BINDINGS = TreeNodeTag[Set[Long]]("SIGNED_ZERO_BINDINGS")

  /** On a zero that [[SIGNED_ZERO_BINDINGS]] substituted: the id of the attribute it replaced. */
  val SIGNED_ZERO_LITERAL = TreeNodeTag[Long]("SIGNED_ZERO_LITERAL")

  /** The most zero bindings of which [[zeroSignVariants]] tries both signs, 2^3 expressions. */
  val MAX_SIGNED_ZERO_BINDINGS = 3

  /**
   * Whether `e` carries `tag` as a mark. A literal carries only [[SIGNED_ZERO_LITERAL]], and only
   * on a FLOAT or DOUBLE zero: a rewrite such as `transformUp` copies the tags of the node it
   * replaces onto a result that has none, which can be a literal shared by every plan, e.g.
   * `Literal.TrueLiteral` from [[BooleanSimplification]] folding a marked constraint.
   */
  def hasMark(e: Expression, tag: TreeNodeTag[_]): Boolean = e match {
    case l: Literal =>
      tag == SIGNED_ZERO_LITERAL && ExprUtils.isFloatingZero(l) && l.containsTag(tag)
    case _ => e.containsTag(tag)
  }

  /** The ids of the [[SIGNED_ZERO_BINDINGS]] of `constraint`, which are on its root. */
  def zeroBindingsOf(constraint: Expression): Set[Long] =
    if (hasMark(constraint, SIGNED_ZERO_BINDINGS)) {
      constraint.getTagValue(SIGNED_ZERO_BINDINGS).get
    } else {
      Set.empty
    }

  /**
   * `constraints`, those of the child of an aggregate grouped by `groupingExpressions`, with a
   * copy marked [[INEXACT_SUBSTITUTION]] in place of each one over a column that a grouping
   * expression of a type with a FLOAT or DOUBLE in it reads. The aggregate outputs such a key
   * normalized, i.e. 0.0 for a group of -0.0 and 0.0 (see `NormalizeFloatingNumbers`), so such a
   * constraint holds on the output only up to the sign of a zero, as one inferred through an
   * equality does: `CAST(d AS STRING) = '-0.0'` holds on the rows of the child, but not on the
   * output row of their group, `GROUP BY d`. A copy, as the child holds the same instances. One
   * that cannot be copied, as `clone` throws, is left out. The marks are set whatever the value
   * of spark.sql.optimizer.inferFailableFiltersFromConstraints: only the readers of the marks check
   * it, as the constraints of a plan are computed once and the plan can be reused after the flag
   * changes.
   */
  def markNormalizedKeys(
      constraints: ExpressionSet,
      groupingExpressions: Seq[Expression]): ExpressionSet = {
    val read = AttributeSet(groupingExpressions
      .filter(g => ExprUtils.holdsFloating(g.dataType)).flatMap(_.references))
    if (read.isEmpty) {
      constraints
    } else {
      ExpressionSet(constraints.toSeq.flatMap { c =>
        if (!c.references.exists(read.contains)) {
          Some(c)
        } else {
          try {
            val copy = c.clone()
            copy.setTagValue(INEXACT_SUBSTITUTION, ())
            Some(copy)
          } catch {
            case NonFatal(_) => None
          }
        }
      })
    }
  }

  // In two steps, as `transform` keeps a node that is equal to what its rule gives, and a zero
  // equals the one of the other sign: the zeros become attributes, which become the other zeros.
  // The other zero keeps SIGNED_ZERO_LITERAL, as `transform` copies the tags of the node it
  // replaces onto a new node that has none, from the zero to its attribute and from that to the
  // other zero. One that lost it would hold the other sign at the place of a zero of the first
  // variant, which `sameWithSigns` rejects.
  private def negateZeros(e: Expression, ids: Set[Long]): Expression = {
    val negated = mutable.HashMap.empty[ExprId, Literal]
    val placeholders = e.transform {
      case l: Literal if hasMark(l, SIGNED_ZERO_LITERAL) &&
          ids.contains(l.getTagValue(SIGNED_ZERO_LITERAL).get) =>
        val placeholder = AttributeReference("zero", l.dataType)()
        negated(placeholder.exprId) = ExprUtils.negateZero(l)
        placeholder
    }
    placeholders.transform {
      case a: AttributeReference if negated.contains(a.exprId) => negated(a.exprId)
    }
  }

  /**
   * `constraint` for each combination of signs of the zeros it substituted (see
   * [[SIGNED_ZERO_BINDINGS]]): first `constraint` itself, then, if it has zero bindings, the one
   * with the sign of every zero changed, then the others. None if the variants cannot tell
   * whether `constraint` has the same value for every sign: it holds a part marked
   * [[INEXACT_SUBSTITUTION]], it has more than [[MAX_SIGNED_ZERO_BINDINGS]] zero bindings, or its
   * marks are inconsistent, i.e. the ids on its root are not the ones on its zeros, or a part
   * below its root has [[SIGNED_ZERO_BINDINGS]] too (e.g. a rule built a new constraint around
   * marked ones). Marks are read by [[hasMark]].
   */
  def zeroSignVariants(constraint: Expression): Option[Seq[Expression]] = {
    consistentZeroBindings(constraint).filter(_.size <= MAX_SIGNED_ZERO_BINDINGS).map { declared =>
      val ids = declared.toSeq
      // The one with every sign changed comes second, so that a caller that stops at the first
      // variant that differs from the first one stops early also for a constraint that differs
      // only when every sign changes, e.g. `CAST(d1 AS STRING) = '-0.0' AND CAST(d2 AS STRING) =
      // '-0.0'` for `d1 = 0.0` and `d2 = 0.0`. They are built lazily, in that order.
      val all = (1 << ids.size) - 1
      val order = if (all == 0) Seq(0) else 0 +: all +: (1 until all)
      order.to(LazyList).map { bits =>
        val negated = ids.zipWithIndex.collect { case (id, i) if (bits & (1 << i)) != 0 => id }
        if (negated.isEmpty) {
          constraint
        } else {
          negateZeros(constraint, negated.toSet)
        }
      }
    }
  }

  /**
   * The [[SIGNED_ZERO_BINDINGS]] of `constraint`, or None if its marks do not say which zeros
   * it substituted: it holds a part marked [[INEXACT_SUBSTITUTION]], the ids on its root are not
   * the ones on its zeros, or a part below its root has [[SIGNED_ZERO_BINDINGS]] too (e.g. a rule
   * built a new constraint around marked ones).
   */
  private def consistentZeroBindings(constraint: Expression): Option[Set[Long]] = {
    val declared = zeroBindingsOf(constraint)
    val used = constraint.collect {
      case l: Literal if hasMark(l, SIGNED_ZERO_LITERAL) => l.getTagValue(SIGNED_ZERO_LITERAL).get
    }.toSet
    val nested = constraint.children.exists(_.exists(hasMark(_, SIGNED_ZERO_BINDINGS)))
    if (constraint.exists(hasMark(_, INEXACT_SUBSTITUTION)) || nested || used != declared) {
      None
    } else {
      Some(declared)
    }
  }

  /**
   * Whether `constraint` has zero bindings (see [[SIGNED_ZERO_BINDINGS]]), no other mark, and
   * every FLOAT or DOUBLE zero in it is an operand, directly or through other operators, only of
   * operators that cannot fail and give equal results for equal operands (see
   * [[ExprUtils.isTotalOperator]]), e.g. `10 / x > 1 AND -0.0D * y > 1.0` from
   * `10 / x > 1 AND d * y > 1.0` and `d = -0.0D`. Then it has the value of the constraint it was
   * inferred from on every row where the zero equals the attribute it replaced, whatever the
   * sign of either, as the parts that hold no zero are the same. Written zeros count too, as a
   * substituted zero that lost its mark would look like one.
   */
  def zerosOnlyUnderTotalOperators(constraint: Expression): Boolean = {
    // Whether `e` holds a FLOAT or DOUBLE zero, and whether every operator above one is total.
    def walk(e: Expression): (Boolean, Boolean) = e match {
      // A literal that is not a scalar, e.g. `array(-0.0D)`, can hold a zero too.
      case l: Literal => (ExprUtils.hasSignedZero(l), true)
      case _ =>
        val results = e.children.map(walk)
        val holdsZero = results.exists(_._1)
        (holdsZero, results.forall(_._2) && (!holdsZero || ExprUtils.isTotalOperator(e)))
    }
    consistentZeroBindings(constraint).exists(_.nonEmpty) && walk(constraint)._2
  }

  /**
   * For `constraint`, a function that tells whether `simplified`, what a variant of `constraint`
   * (see [[zeroSignVariants]]) simplified to, may still hold a FLOAT or DOUBLE zero that comes
   * from a substituted zero: a scalar zero that carries [[SIGNED_ZERO_LITERAL]], or one that
   * `constraint` does not hold without a tag (compared by raw bits, which tell -0.0 from 0.0),
   * e.g. one that a rule folded out of a substituted zero, or any non-null literal of a type
   * with a FLOAT or DOUBLE in it that is not a scalar, e.g. `array(-0.0D)` folded from
   * `array(d)`, as this does not look into its value. It reads `constraint` once for all
   * variants. For a constraint without zero bindings it is always false.
   *
   * Only the check of a non-scalar literal is needed, as [[sameWithSigns]] compares those by
   * `==`, which takes `array(-0.0D)` and `array(0.0D)` as equal. The checks of a scalar zero are
   * on the safe side: variants that [[sameWithSigns]] takes as the same have the same value on
   * every row also when they hold a substituted zero, e.g. `y - IF(CAST(d AS STRING) = '-0.0',
   * d * y, -0.0D * y) > 1.0D` for `d = -0.0D`, which simplifies to `y - -0.0D * y > 1.0D` for
   * either sign, and is not added.
   */
  def holdsSubstitutedZero(constraint: Expression): Expression => Boolean = {
    if (zeroBindingsOf(constraint).isEmpty) {
      _ => false
    } else {
      val written = constraint.collect {
        case l: Literal if ExprUtils.isFloatingZero(l) && !l.containsTag(SIGNED_ZERO_LITERAL) =>
          (l.dataType, ExprUtils.zeroBits(l))
      }.toSet
      simplified => simplified.exists {
        case l: Literal if ExprUtils.isFloatingZero(l) =>
          l.containsTag(SIGNED_ZERO_LITERAL) ||
            !written.contains((l.dataType, ExprUtils.zeroBits(l)))
        case l: Literal => l.value != null && !ExprUtils.isFloatingScalar(l.dataType) &&
          ExprUtils.holdsFloating(l.dataType)
        case _ => false
      }
    }
  }

  /**
   * Whether `a` and `b` are the same expression with the same zeros in the same places: equal as
   * trees, without canonicalization, and with the same FLOAT and DOUBLE zeros, by raw bits, in
   * the same order. Tree equality alone takes -0.0 and 0.0 as equal, and a comparison that
   * reorders operands, as `semanticEquals` does, or ignores where each zero is, can take two
   * variants that differ only in where a -0.0 sits as the same.
   */
  def sameWithSigns(a: Expression, b: Expression): Boolean = {
    def zeros(e: Expression): Seq[(DataType, Long)] = e.collect {
      case l: Literal if ExprUtils.isFloatingZero(l) => (l.dataType, ExprUtils.zeroBits(l))
    }
    a == b && zeros(a) == zeros(b)
  }
}

trait ConstraintHelper {

  /**
   * Infers an additional set of constraints from a given set of equality constraints.
   * For e.g., if an operator has constraints of the form (`a = 5`, `a = b`), this returns an
   * additional constraint of the form `b = 5`.
   */
  def inferAdditionalConstraints(constraints: ExpressionSet): ExpressionSet = {
    var inferredConstraints = ExpressionSet()
    // IsNotNull should be constructed by `constructIsNotNullConstraints`.
    val predicates = constraints.filterNot(_.isInstanceOf[IsNotNull])
    predicates.foreach {
      case eq @ EqualTo(l: Attribute, r: Attribute) =>
        // Also remove EqualNullSafe with the same l and r to avoid Once strategy's idempotence
        // is broken. l = r and l <=> r can infer l <=> l and r <=> r which is useless.
        val candidateConstraints = predicates - eq - EqualNullSafe(l, r)
        val inexact = ExprUtils.holdsFloating(l.dataType)
        inferredConstraints ++= replaceConstraints(candidateConstraints, l, r, inexact)
        inferredConstraints ++= replaceConstraints(candidateConstraints, r, l, inexact)
      case eq @ EqualTo(l @ Cast(_: Attribute, _, _, _), r: Attribute) =>
        inferredConstraints ++= replaceConstraints(
          predicates - eq - EqualNullSafe(l, r), r, l, ExprUtils.holdsFloating(r.dataType))
      case eq @ EqualTo(l: Attribute, r @ Cast(_: Attribute, _, _, _)) =>
        inferredConstraints ++= replaceConstraints(
          predicates - eq - EqualNullSafe(l, r), l, r, ExprUtils.holdsFloating(l.dataType))
      case _ => // No inference
    }

    inferredConstraints -- constraints -- constraints.map(unwrapInferredFilters)
  }

  /**
   * Infers additional constraints by substituting known attribute-to-literal bindings into
   * non-equality predicates. For example, given `a = 5` and `b >= a`, infers `b >= 5`.
   *
   * Attribute-to-attribute (and cast-form) [[EqualTo]] and all [[EqualNullSafe]] predicates are
   * excluded from substitution targets.
   * Substituting into attribute-attribute [[EqualTo]] would duplicate work already done by the
   * transitivity case in [[inferAdditionalConstraints]] (e.g. `a = 5` and `b = a` imply `b = 5`,
   * already derived there). Substituting into [[EqualNullSafe]] would produce a structurally
   * distinct form (e.g. `b <=> 5`) that downstream rules (such as subquery-reuse matching)
   * treat differently from the [[EqualTo]] form, leading to duplicate subqueries being generated.
   */
  def inferConstraintsFromLiteralBindings(constraints: ExpressionSet): ExpressionSet = {
    // Collect attr -> literal bindings, guarded by binary-stable collation so that
    // the substitution is semantically safe (non-binary-stable collations may equate
    // strings that are binary-distinct, so substituting the literal would change results).
    // A binding that is itself an inferred, marked constraint needs no mark of its own: the
    // marks of what it is substituted into depend only on the literal (see
    // ConstraintHelper.INEXACT_SUBSTITUTION), since the binding holds on every row.
    val bindings: Map[Attribute, Literal] = constraints.collect {
      case EqualTo(a: Attribute, l: Literal) if isBinaryStable(a.dataType) => a -> l
      case EqualTo(l: Literal, a: Attribute) if isBinaryStable(a.dataType) => a -> l
    }.toMap

    if (bindings.isEmpty) return ExpressionSet()

    val targets = constraints.filterNot {
      // attr=attr EqualTo: already covered by inferAdditionalConstraints (transitivity).
      // cast-equality EqualTo: would produce redundant cast literals derivable from that path.
      // EqualNullSafe: substituting a literal produces a structurally distinct b <=> lit form
      // that subquery-reuse matching treats differently from b = lit, causing duplicate subqueries.
      // IsNotNull: handled separately by constructIsNotNullConstraints.
      case EqualTo(_: Attribute, _: Attribute) => true
      case EqualTo(Cast(_: Attribute, _, _, _), _: Attribute) => true
      case EqualTo(_: Attribute, Cast(_: Attribute, _, _, _)) => true
      case _: EqualNullSafe | _: IsNotNull => true
      case _ => false
    }

    var inferred = ExpressionSet()
    bindings.foreach { case (attr, lit) =>
      if (ExprUtils.isFloatingZero(lit)) {
        // A copy, so that the tag is not set on `lit`, which the binding `attr = lit` holds. A
        // constraint added as a filter keeps the tagged copy, so a constraint inferred again
        // from that filter holds a tagged zero without the id on its root, which
        // `zeroSignVariants` takes as inconsistent marks.
        val zero = Literal(lit.value, lit.dataType)
        zero.setTagValue(ConstraintHelper.SIGNED_ZERO_LITERAL, attr.exprId.id)
        inferred ++= replaceConstraints(targets, attr, zero, inexact = false, Some(attr.exprId.id))
      } else {
        inferred ++= replaceConstraints(targets, attr, lit, ExprUtils.hasSignedZero(lit))
      }
    }
    inferred -- constraints -- constraints.map(unwrapInferredFilters)
  }

  // Not with `transform`, which would copy the tags of a marker onto its child, which can be
  // shared: the `destination` of a substitution, or a part of an existing constraint in the
  // comparison with the inferred ones.
  private def unwrapInferredFilters(expression: Expression): Expression =
    if (!expression.containsPattern(INFERRED_FILTER)) {
      expression
    } else {
      expression match {
        case InferredFilter(child, _) => unwrapInferredFilters(child)
        case e => e.mapChildren(unwrapInferredFilters)
      }
    }

  /**
   * Replaces `source` with `destination` in `constraints`. A constraint that changes loses its
   * `InferredFilter` markers, as it holds on other inputs, and keeps the marks of those markers,
   * unless it becomes `destination`. With `inexact`, marks the constraints that change as
   * [[ConstraintHelper.INEXACT_SUBSTITUTION]]. With `zeroOf`, `destination` is a scalar zero that
   * carries that id, and they get it in [[ConstraintHelper.SIGNED_ZERO_BINDINGS]].
   */
  private def replaceConstraints(
      constraints: ExpressionSet,
      source: Expression,
      destination: Expression,
      inexact: Boolean,
      zeroOf: Option[Long] = None): ExpressionSet = {
    def unwrapChanged(before: Expression, after: Expression): Expression = {
      // A substituted constraint must be evaluated on the inputs where it is inferred.
      if (after.fastEquals(before)) {
        after
      } else {
        val unwrapped = unwrapInferredFilters(after)
        if ((unwrapped ne after) && (unwrapped ne destination)) {
          val markers = after.collect { case f: InferredFilter => f }
          if (markers.exists(_.containsTag(ConstraintHelper.INEXACT_SUBSTITUTION))) {
            unwrapped.setTagValue(ConstraintHelper.INEXACT_SUBSTITUTION, ())
          }
          val ids = (unwrapped +: markers)
            .flatMap(_.getTagValue(ConstraintHelper.SIGNED_ZERO_BINDINGS)).flatten.toSet
          if (ids.nonEmpty) {
            unwrapped.setTagValue(ConstraintHelper.SIGNED_ZERO_BINDINGS, ids)
          }
        }
        unwrapped
      }
    }
    if (isBinaryStable(source.dataType)) {
      constraints.map(c => markIfChanged(c, unwrapChanged(c, c transform {
        case e: Expression if e.semanticEquals(source) => destination
      }), destination, inexact, zeroOf))
    } else {
      constraints.map(c => markIfChanged(c, unwrapChanged(c, c transform {
        case b: BinaryComparison if sameCollationOperand(b, source) =>
          b.withNewChildren(b.children.map { c =>
            if (c.semanticEquals(source)) destination else c
          })
      }), destination, inexact, zeroOf))
    }
  }

  // A rewrite that changed something is a new expression, which gets the marks, unless it is
  // `destination` itself (the constraint was `source`, or a marker of it): that is the binding's
  // literal or an attribute, which other constraints hold as well, and a mark there would be on
  // them too.
  private def markIfChanged(
      original: Expression,
      rewritten: Expression,
      destination: Expression,
      inexact: Boolean,
      zeroOf: Option[Long]): Expression = {
    if ((rewritten ne original) && (rewritten ne destination)) {
      if (inexact) {
        rewritten.setTagValue(ConstraintHelper.INEXACT_SUBSTITUTION, ())
      }
      zeroOf.foreach { id =>
        // The ids of `original` and of `rewritten`: a new root has copied those of `original`,
        // and the child of a marker at the root of `original` has its own.
        val ids = Seq(original, rewritten)
          .flatMap(_.getTagValue(ConstraintHelper.SIGNED_ZERO_BINDINGS)).flatten.toSet
        rewritten.setTagValue(ConstraintHelper.SIGNED_ZERO_BINDINGS, ids + id)
      }
    }
    rewritten
  }

  private def sameCollationOperand(b: BinaryComparison, source: Expression): Boolean =
    (b.left.semanticEquals(source) || b.right.semanticEquals(source)) &&
      b.left.dataType == source.dataType && b.right.dataType == source.dataType

  /**
   * Infers a set of `isNotNull` constraints from null intolerant expressions as well as
   * non-nullable attributes. For e.g., if an expression is of the form (`a > 5`), this
   * returns a constraint of the form `isNotNull(a)`
   */
  def constructIsNotNullConstraints(
      constraints: ExpressionSet,
      output: Seq[Attribute]): ExpressionSet = {
    // First, we propagate constraints from the null intolerant expressions.
    var isNotNullConstraints = constraints.flatMap(inferIsNotNullConstraints(_))

    // Second, we infer additional constraints from non-nullable attributes that are part of the
    // operator's output
    val nonNullableAttributes = output.filterNot(_.nullable)
    isNotNullConstraints ++= nonNullableAttributes.map(IsNotNull)

    isNotNullConstraints -- constraints
  }

  /**
   * Infer the Attribute-specific IsNotNull constraints from the null intolerant child expressions
   * of constraints.
   */
  private def inferIsNotNullConstraints(constraint: Expression): Seq[Expression] =
    constraint match {
      // When the root is IsNotNull, we can push IsNotNull through the child null intolerant
      // expressions
      case IsNotNull(expr) => scanNullIntolerantAttribute(expr).map(IsNotNull(_))
      // Constraints always return true for all the inputs. That means, null will never be returned.
      // Thus, we can infer `IsNotNull(constraint)`, and also push IsNotNull through the child
      // null intolerant expressions.
      case _ => scanNullIntolerantAttribute(constraint).map(IsNotNull(_))
    }

  @tailrec
  private def isExtractOnly(e: Expression): Boolean = e match {
    case g: GetStructField => isExtractOnly(g.child)
    case g: GetArrayStructFields => isExtractOnly(g.child)
    case _: Attribute => true
    case _ => false
  }


  /**
   * Recursively explores the expressions which are null intolerant and returns all
   * attributes/ExtractValues in these expressions for scalar/nested types respectively.
   */
  private def scanNullIntolerantAttribute(expr: Expression): Seq[Expression] = expr match {
    case e: ExtractValue if isExtractOnly(e) => Seq(e)
    case a: Attribute => Seq(a)
    case e if e.nullIntolerant => expr.children.flatMap(scanNullIntolerantAttribute)
    case _ => Seq.empty[Attribute]
  }
}
