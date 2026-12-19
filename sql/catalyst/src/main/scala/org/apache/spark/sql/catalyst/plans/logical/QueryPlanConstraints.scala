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

private[catalyst] object ConstraintHelper {
  /**
   * Marks a constraint that may not hold for a row where an operator tells two equal values
   * apart, as it was built by replacing a value with one that is only equal to it: a value of a
   * type with a FLOAT or DOUBLE in it that is not a scalar zero, or an attribute through an
   * equality of values of such a type, e.g. `a = b` for DOUBLE `a` and `b` (SPARK-61139), or a
   * part that an alias replaced while only equal to it up to the sign of a zero (see
   * `UnaryNode.getAllValidConstraints`). A union marks a constraint that it keeps from its
   * children if it has marks in either of them. A constraint inferred from a marked one is marked
   * too, as a rewrite of an expression keeps its tags. The mark is on the constraint itself, and
   * not on what it holds. A constraint that is added to the plan as a filter keeps its mark.
   *
   * Only the rescue of `InferFiltersFromConstraints` reads the mark. It simplifies only the
   * constraints that a condition gives from its own conjuncts and the bindings below it, and
   * leaves out a marked binding, so a rule that builds a constraint from others without its mark
   * does not lead it to simplify one that it should leave alone. A rewrite can copy a mark onto a
   * part that the marked constraint shares with the plan, e.g. `y > 1.0` that
   * [[org.apache.spark.sql.catalyst.optimizer.BooleanSimplification]] gives for
   * `FALSE OR y > 1.0`, which then counts as marked and is not rescued.
   */
  val INEXACT_SUBSTITUTION = TreeNodeTag[Unit]("INEXACT_SUBSTITUTION")

  /**
   * On a constraint that was inferred by replacing an attribute with a scalar FLOAT or DOUBLE
   * zero, e.g. `CAST(d AS STRING) = '0.0'` for `d = -0.0`: the ids of those attributes. Such a
   * constraint holds for the zero of either sign if it is simplified to the same expression for
   * both (see [[zeroSignVariants]]). The zeros that replaced them carry [[SIGNED_ZERO_LITERAL]].
   * If the ids on the constraint and on its literals do not agree, e.g. when a rule built the
   * constraint around marked parts, the constraint is treated as inexact.
   */
  val SIGNED_ZERO_BINDINGS = TreeNodeTag[Set[Long]]("SIGNED_ZERO_BINDINGS")

  /** On a zero that replaced an attribute: the id of the attribute. */
  val SIGNED_ZERO_LITERAL = TreeNodeTag[Long]("SIGNED_ZERO_LITERAL")

  /** The most attributes of which [[zeroSignVariants]] tries both signs, 2^3 expressions. */
  val MAX_SIGNED_ZERO_BINDINGS = 3

  /**
   * Whether `e` carries `tag` as a mark. A literal carries only [[SIGNED_ZERO_LITERAL]], and only
   * on a FLOAT or DOUBLE zero: a rewrite such as `transformUp` copies the tags of the node it
   * replaces onto a result that has none, which can be a literal shared by every plan, e.g.
   * `Literal.TrueLiteral` from [[BooleanSimplification]] folding a marked filter.
   */
  def hasMark(e: Expression, tag: TreeNodeTag[_]): Boolean = e match {
    case l: Literal =>
      tag == SIGNED_ZERO_LITERAL && ExprUtils.isFloatingZero(l) && l.containsTag(tag)
    case _ => e.containsTag(tag)
  }

  /**
   * The ids of the [[SIGNED_ZERO_BINDINGS]] of `constraint`, which are on its root. A constraint
   * has an attribute, so it is not a literal, whose marks [[hasMark]] ignores.
   */
  def zeroBindingsOf(constraint: Expression): Set[Long] =
    constraint.getTagValue(SIGNED_ZERO_BINDINGS).getOrElse(Set.empty)

  // In two steps, as `transform` keeps a node that is equal to what its rule gives, and a zero
  // equals the one of the other sign: the zeros become attributes, which become the other zeros.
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
   * The expressions that `constraint` is for each combination of signs of the zeros that
   * replaced attributes in it, the first being `constraint` and the second, if there is a zero,
   * the one with the sign of every zero changed, or None if it may hold only for the
   * sign it has: it holds a part marked [[INEXACT_SUBSTITUTION]], the ids of the zeros in it are
   * not the ones on its root, which includes a mark on a part below the root (a rule that
   * combines constraints builds a new one around the marked parts), or it has more than
   * [[MAX_SIGNED_ZERO_BINDINGS]] of them. Marks are read by [[hasMark]].
   */
  def zeroSignVariants(constraint: Expression): Option[Seq[Expression]] = {
    val declared = zeroBindingsOf(constraint)
    val used = constraint.collect {
      case l: Literal if hasMark(l, SIGNED_ZERO_LITERAL) => l.getTagValue(SIGNED_ZERO_LITERAL).get
    }.toSet
    val nested = constraint.children.exists(_.exists(hasMark(_, SIGNED_ZERO_BINDINGS)))
    if (constraint.exists(hasMark(_, INEXACT_SUBSTITUTION)) || nested || used != declared ||
        declared.size > MAX_SIGNED_ZERO_BINDINGS) {
      None
    } else {
      val ids = declared.toSeq
      // The one with every sign changed comes second: a caller that stops at the first variant
      // whose simplified form differs from that of the first then stops there for a constraint
      // that differs only when every sign changes, e.g. `CAST(d1 AS STRING) = '-0.0' AND
      // CAST(d2 AS STRING) = '-0.0'` for `d1 = 0.0` and `d2 = 0.0`. Built one at a time, as the
      // caller looks at them in order.
      val all = (1 << ids.size) - 1
      val order = if (all == 0) Seq(0) else 0 +: all +: (1 until all)
      Some(order.to(LazyList).map { bits =>
        val negated = ids.zipWithIndex.collect { case (id, i) if (bits & (1 << i)) != 0 => id }
        if (negated.isEmpty) {
          constraint
        } else {
          negateZeros(constraint, negated.toSet)
        }
      })
    }
  }

  /**
   * For `constraint`, whether `simplified`, what a variant of it (see [[zeroSignVariants]])
   * simplified to, still holds a FLOAT or DOUBLE zero that the substitution of a zero into
   * `constraint` can have left: a scalar zero that carries [[SIGNED_ZERO_LITERAL]], or one that is
   * not a zero that `constraint` had before it (by its raw bits, which tell -0.0 from 0.0), e.g.
   * one that a rule folded out of it or that lost its tag, or any non-null literal of a type with a
   * FLOAT or DOUBLE in it that is not a scalar, e.g. `array(-0.0D)` folded from `array(d)`, as this
   * does not look into its value, and [[sameWithSigns]] compares such literals by `==`, which takes
   * `array(-0.0D)` and `array(0.0D)` as equal. A constraint with no zero bindings is not looked at,
   * as it holds only the zeros of the plan. `constraint` is read once for all of its variants.
   */
  def holdsSubstitutedZero(constraint: Expression): Expression => Boolean = {
    if (zeroBindingsOf(constraint).isEmpty) {
      _ => false
    } else {
      val written = constraint.collect {
        case l: Literal if ExprUtils.isFloatingZero(l) && !hasMark(l, SIGNED_ZERO_LITERAL) =>
          (l.dataType, ExprUtils.zeroBits(l))
      }.toSet
      simplified => simplified.exists {
        case l: Literal if ExprUtils.isFloatingZero(l) =>
          hasMark(l, SIGNED_ZERO_LITERAL) ||
            !written.contains((l.dataType, ExprUtils.zeroBits(l)))
        case l: Literal => l.value != null && !ExprUtils.isFloatingScalar(l.dataType) &&
          ExprUtils.holdsFloating(l.dataType)
        case _ => false
      }
    }
  }

  /**
   * Whether `a`, which is `semanticEquals` to `b`, may differ from it in the sign of a zero, as
   * `semanticEquals` takes -0.0 and 0.0 as equal: their FLOAT and DOUBLE zeros differ by raw bits
   * (in any order, as `semanticEquals` reorders operands), or either holds a non-null literal of
   * a type with a FLOAT or DOUBLE in it that is not a scalar, which this does not look into.
   */
  def maySignDiffer(a: Expression, b: Expression): Boolean = {
    def zeros(e: Expression): Map[(DataType, Long), Int] = e.collect {
      case l: Literal if ExprUtils.isFloatingZero(l) => (l.dataType, ExprUtils.zeroBits(l))
    }.groupBy(identity).view.mapValues(_.size).toMap
    def holdsNonScalar(e: Expression): Boolean = e.exists {
      case l: Literal => l.value != null && !ExprUtils.isFloatingScalar(l.dataType) &&
        ExprUtils.holdsFloating(l.dataType)
      case _ => false
    }
    zeros(a) != zeros(b) || holdsNonScalar(a) || holdsNonScalar(b)
  }

  /** Whether `e` or a part of it carries one of the marks of this object. */
  def holdsMarks(e: Expression): Boolean = e.exists { p =>
    hasMark(p, INEXACT_SUBSTITUTION) || hasMark(p, SIGNED_ZERO_BINDINGS) ||
      hasMark(p, SIGNED_ZERO_LITERAL)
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
    // A literal may be only equal to the value (see INEXACT_SUBSTITUTION): two equal FLOAT or
    // DOUBLE values differ at most in the sign of a zero, so a binding that is itself marked,
    // being inferred, needs no mark of its own to be exact for another literal.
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
        // A copy, so that the tag is not set on `lit`, which the binding `attr = lit` holds. The
        // copy is in the constraints inferred here, and enters the plan with its tag where one of
        // them is added as a filter as it is. A constraint built from such a filter later holds
        // the tagged zero without its id on its root, so `zeroSignVariants` does not simplify it.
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
        // As `transformDown` did, which does not apply the rule to its own result.
        case InferredFilter(child, _) => child.mapChildren(unwrapInferredFilters)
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
  // them too. A constraint that `canAdd` accepts as it is enters the plan as a filter with its
  // marks.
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
