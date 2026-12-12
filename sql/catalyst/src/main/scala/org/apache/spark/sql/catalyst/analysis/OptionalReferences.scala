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

package org.apache.spark.sql.catalyst.analysis

import org.apache.spark.sql.catalyst.expressions.{
  Alias,
  Attribute,
  AttributeSeq,
  Expression,
  Literal,
  SubqueryExpression
}
import org.apache.spark.sql.catalyst.plans.logical.{
  LogicalPlan,
  SupervisingCommand,
  WithWindowDefinition
}
import org.apache.spark.sql.catalyst.trees.TreeNodeTag

/**
 * Optional references: a `?` directly after the name of a column or variable reference makes the
 * reference optional. When name resolution finds no column or variable of that name, the
 * reference resolves to a static NULL of type VOID instead of raising a not-found error. Ambiguity
 * and type errors are still raised. The `?` follows the last part of the name, and the parts
 * before it are a qualifier: a missing field of a struct is not optional.
 *
 * {{{
 *   -- `t` has a column `id` but no column `name`:
 *   SELECT id?, name?, t.name? FROM t;
 *   -- Project [id#1, null AS name#2, null AS name#3]
 * }}}
 */
object OptionalReferences {

  /**
   * Marks a reference whose name is followed by `?`: an [[UnresolvedAttribute]] or a lambda
   * variable from the parser, or a [[TempResolvedColumn]] that keeps the marker of its column.
   */
  val OPTIONAL_REFERENCE: TreeNodeTag[Unit] = TreeNodeTag[Unit]("optionalReference")

  /**
   * Marks the NULL that an unresolvable optional reference resolves to, see [[nullReference]], and
   * the alias that names it, see [[implicitAlias]].
   *
   * The tag that the parser sets, [[OPTIONAL_REFERENCE]], describes the statement: it is a fact
   * about the reference as written, which stays true in every analysis of the plan. The generic
   * transforms of a tree copy the tags of a node to the node that replaces it, but only if that
   * node has no tags of its own, see `TreeNode.copyTagsFrom`. A rule that rebuilds a reference in
   * another way forwards it itself, with [[withOptionalMarkerOf]]. This tag records a decision of
   * one analysis, that a reference matched nothing, on the NULL and the alias that this analysis
   * creates. Only the analyzer sets it, and only on these nodes: the plan that the analyzer
   * receives can be analyzed again later, e.g. from a plan cache, against a relation that has the
   * column by then.
   */
  val NULL_REFERENCE: TreeNodeTag[Unit] = TreeNodeTag[Unit]("optionalReferenceNull")

  /** Marks `expression`, a name followed by `?`, as an optional reference. */
  def markOptional(expression: Expression): Unit =
    expression.setTagValue(OPTIONAL_REFERENCE, ())

  /** Returns true if `expression` is marked as an optional reference. */
  def isOptional(expression: Expression): Boolean =
    expression.getTagValue(OPTIONAL_REFERENCE).isDefined

  /**
   * Gives `expression`, a name that a rule rebuilt from `source`, the optional marker of `source`,
   * which a case class copy or a constructor does not keep.
   */
  def withOptionalMarkerOf[T <: Expression](expression: T, source: Expression): T = {
    if (isOptional(source)) {
      markOptional(expression)
    }
    expression
  }

  /**
   * Returns the first unresolved optional reference in `expression`, including in the plans of
   * its subquery expressions, or None.
   */
  def unresolvedOptionalReference(expression: Expression): Option[Expression] = {
    expression.find(e => !e.resolved && isOptional(e)).orElse {
      expression
        .collect { case subquery: SubqueryExpression => subquery.plan }
        .iterator
        .flatMap(plan => unresolvedOptionalReference(plan))
        .nextOption()
    }
  }

  /**
   * Returns the first unresolved optional reference of the operators of `plan`, including in the
   * plans of their subquery expressions and in the plans and expressions that an operator keeps
   * outside of its children and expressions, or None: the common table expressions of
   * `UnresolvedWith`, the query of a command such as EXPLAIN or DESCRIBE QUERY, and the window
   * specifications of a WINDOW clause. The plans of subquery expressions are inner children of the
   * operator as well, and are searched once, as a part of its expressions.
   */
  def unresolvedOptionalReference(plan: LogicalPlan): Option[Expression] = {
    val expressions = plan match {
      case withWindows: WithWindowDefinition =>
        plan.expressions ++ withWindows.windowDefinitions.values
      case _ =>
        plan.expressions
    }
    val supervisedPlans = plan match {
      case command: SupervisingCommand => Seq(supervisedPlan(command))
      case _ => Nil
    }
    expressions.iterator
      .flatMap(expression => unresolvedOptionalReference(expression))
      .nextOption()
      .orElse {
        val subqueryPlans = plan.expressions.flatMap(_.collect {
          case subquery: SubqueryExpression => subquery.plan
        })
        plan.innerChildren.iterator
          .collect {
            case innerPlan: LogicalPlan if !subqueryPlans.exists(_ eq innerPlan) => innerPlan
          }
          .flatMap(innerPlan => unresolvedOptionalReference(innerPlan))
          .nextOption()
      }
      .orElse {
        (plan.children ++ supervisedPlans).iterator
          .flatMap(child => unresolvedOptionalReference(child))
          .nextOption()
      }
  }

  /** Returns the plan that `command` supervises, which is not a child of the command. */
  private def supervisedPlan(command: SupervisingCommand): LogicalPlan = {
    var supervisedPlan: LogicalPlan = null
    command.withTransformedSupervisedPlan { plan =>
      supervisedPlan = plan
      plan
    }
    supervisedPlan
  }

  /** The static NULL of type VOID that an unresolvable optional reference resolves to. */
  def nullReference(): Literal = {
    val nullReference = Literal(null)
    nullReference.setTagValue(NULL_REFERENCE, ())
    nullReference
  }

  /**
   * Returns true if `expression` is a [[nullReference]], i.e. the result of an optional reference
   * that did not resolve to a column or variable, or the [[implicitAlias]] that names
   * one. [[isNullReferenceAlias]] tells the alias apart.
   */
  def isNullReference(expression: Expression): Boolean =
    expression.getTagValue(NULL_REFERENCE).isDefined

  /**
   * Returns the alias that gives `child`, the result of a top-level reference, the name `name` of
   * the reference, see [[markImplicitAlias]].
   */
  def implicitAlias(child: Expression, name: String): Alias =
    markImplicitAlias(Alias(child, name)())

  /**
   * Marks `alias`, which gives the result of a top-level reference the name of the reference, if
   * that result is a [[nullReference]]. Such an alias is only there for the name of the output
   * column, which ORDER BY and HAVING can reference. Unlike other aliases of a SELECT list,
   * including `missing? AS m`, it is neither a lateral column alias nor an alias that GROUP BY
   * can reference, so that a reference without `?` is not found, see [[isNullReferenceAlias]].
   *
   * {{{
   *   SELECT missing?, missing? IS NULL, missing + 1 FROM t;
   *   -- NULL, true, and UNRESOLVED_COLUMN for the `missing` without `?`
   * }}}
   */
  def markImplicitAlias(alias: Alias): Alias = {
    if (isNullReference(alias.child)) {
      alias.setTagValue(NULL_REFERENCE, ())
    }
    alias
  }

  /** Returns true if `expression` is the [[implicitAlias]] of a [[nullReference]]. */
  def isNullReferenceAlias(expression: Expression): Boolean = expression match {
    case alias: Alias => alias.getTagValue(NULL_REFERENCE).isDefined
    case _ => false
  }

  /**
   * Returns true if the optional name `nameParts` resolves to [[nullReference]] after it failed
   * to resolve against `attributeGroups`. The name resolution of attributes,
   * [[AttributeSeq.getCandidatesForResolution]], and of variables, `isVariableQualifier`, decide
   * what the name is, so that `?` turns only a name that they resolve to nothing into NULL:
   *  - no prefix of the name, nor the name itself, resolves to an attribute of a group. If one
   *    does, the name is found but not usable, e.g. because it references a column that is not
   *    grouped, or its rest is a field of the attribute, which is not optional; a prefix that
   *    resolves to more than one attribute of a group keeps its ambiguity error;
   *  - the parts before the last one, if any, qualify an attribute of a group or a variable, see
   *    `VariableResolution.isVariableQualifier`. A namespace without the table is not a qualifier,
   *    so `default.id?` and `system.v?` fail like without `?`, and so does a misspelled qualifier.
   *
   * `attributeGroups` are the groups of attributes that the name resolution tries one after the
   * other, such as the SELECT list and then the input of the SELECT list for ORDER BY.
   *
   * {{{
   *   -- `t` is the table `spark_catalog.default.t` with the columns `id` and
   *   -- `addr STRUCT<city STRING>`:
   *   name?           -- NULL
   *   t.name?         -- NULL: `t` qualifies `id`
   *   default.t.name? -- NULL
   *   ghost.id?       -- not NULL: `ghost` qualifies nothing
   *   default.id?     -- not NULL: `default` qualifies nothing without `t`
   *   addr.zip?       -- not NULL: `addr` is a column, so `zip` is a field
   *   -- `l` and `r` both have a struct column `s`:
   *   s.y?            -- not NULL: `s` is ambiguous
   * }}}
   */
  def resolvesToNull(
      nameParts: Seq[String],
      attributeGroups: Seq[Seq[Attribute]],
      resolver: Resolver,
      isVariableQualifier: Seq[String] => Boolean): Boolean = {
    val attributeSeqs = attributeGroups.map(new AttributeSeq(_))
    val isReference = attributeSeqs.exists { attributeSeq =>
      (1 to nameParts.length).exists { length =>
        val (candidates, _) =
          attributeSeq.getCandidatesForResolution(nameParts.take(length), resolver)
        candidates.nonEmpty
      }
    }
    val qualifier = nameParts.init
    !isReference && (qualifier.isEmpty || isVariableQualifier(qualifier) ||
      attributeGroups.exists(qualifiesAttribute(qualifier, _, resolver)))
  }

  /** Returns true if `qualifier` and the name of an attribute of `attributes` resolve to it. */
  private def qualifiesAttribute(
      qualifier: Seq[String],
      attributes: Seq[Attribute],
      resolver: Resolver): Boolean = {
    val attributeSeq = new AttributeSeq(attributes)
    attributes.map(_.name).distinct.exists { name =>
      val (candidates, nestedFields) =
        attributeSeq.getCandidatesForResolution(qualifier :+ name, resolver)
      candidates.nonEmpty && nestedFields.isEmpty
    }
  }
}
