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

import scala.util.control.NonFatal

import org.apache.spark.sql.catalyst.expressions.{
  Alias,
  Attribute,
  BinaryComparison,
  Cast,
  Expression,
  ExprId,
  In,
  InSubquery,
  ListQuery,
  Literal,
  NamedExpression,
  OuterReference,
  ScalarSubquery
}
import org.apache.spark.sql.catalyst.plans.logical.{
  CTERelationDef,
  CTERelationRef,
  Distinct,
  Filter,
  GlobalLimit,
  LocalLimit,
  LogicalPlan,
  OneRowRelation,
  Project,
  Sort,
  SubqueryAlias,
  View,
  WithCTE
}
import org.apache.spark.sql.catalyst.trees.TreePattern.{BINARY_COMPARISON, IN, IN_SUBQUERY}
import org.apache.spark.sql.catalyst.util.CharVarcharUtils
import org.apache.spark.sql.catalyst.util.CharVarcharUtils.createStringRPad
import org.apache.spark.sql.types.{CharType, Metadata, StringType}
import org.apache.spark.unsafe.types.UTF8String

/**
 * Helper object used by the [[ApplyCharTypePadding]] rule. This object is under catalyst
 * package in order to make the methods accessible to single-pass [[Resolver]].
 */
object ApplyCharTypePaddingHelper {

  object AttrOrOuterRef {
    def unapply(e: Expression): Option[Attribute] = e match {
      case a: Attribute => Some(a)
      case OuterReference(a: Attribute) => Some(a)
      case _ => None
    }
  }

  /** Extracts a string attribute, or an outer reference to one, of char type, and its type. */
  private object CharAttrOrOuterRef {
    def unapply(e: Expression): Option[(Attribute, CharType)] = e match {
      case AttrOrOuterRef(attr) if attr.dataType.isInstanceOf[StringType] =>
        CharVarcharUtils.getRawType(attr.metadata).collect { case c: CharType => attr -> c }
      case _ => None
    }
  }

  private[sql] def readSidePadding(
      relation: LogicalPlan,
      cleanedRelation: () => LogicalPlan): (LogicalPlan, Seq[(Attribute, Attribute)]) = {
    val projectList = relation.output.map { attr =>
      CharVarcharUtils.addPaddingForScan(attr) match {
        case ne: NamedExpression => ne
        case other => Alias(other, attr.name)(explicitMetadata = Some(attr.metadata))
      }
    }
    if (projectList == relation.output) {
      relation -> Nil
    } else {
      val newPlan = Project(projectList, cleanedRelation())
      newPlan -> relation.output.zip(newPlan.output)
    }
  }

  private[sql] def paddingForStringComparison(
      plan: LogicalPlan,
      padCharCol: Boolean): LogicalPlan = {
    val constantString = new ConstantString(plan)
    plan.resolveOperatorsUpWithSubqueriesAndPruning(
        _.containsAnyPattern(BINARY_COMPARISON, IN, IN_SUBQUERY)) {
      case operator =>
        operator.transformExpressionsUpWithPruning(
            _.containsAnyPattern(BINARY_COMPARISON, IN, IN_SUBQUERY)) {
          case e if !e.childrenResolved => e
          case withChildrenResolved =>
            singleNodePaddingForStringComparison(withChildrenResolved, padCharCol, constantString)
        }
    }
  }

  /**
   * Extracts the constant that an expression compared with a char type column is padded like:
   * the expression itself if it is foldable, or the constant string that an uncorrelated scalar
   * subquery returns, e.g. `(SELECT 'a')`, `(SELECT 'a' FROM (SELECT 1) s)`, or
   * `(SELECT v FROM cte)` where `cte` is `SELECT 'a' AS v`. The optimizer replaces such a
   * subquery with its constant, so it has to be padded like the constant. A subquery that returns
   * a table column is compared without padding, as a direct comparison with a STRING column is,
   * even when that column is of char type. Other subqueries, e.g. a UNION ALL of constants, a
   * constant over a relation or an aggregate, are not recognized and stay unpadded.
   */
  private[sql] class ConstantString(plan: LogicalPlan) {
    private lazy val cteDefs: Map[Long, LogicalPlan] =
      plan.collectWithSubqueries { case d: CTERelationDef => d.id -> d.child }.toMap

    def unapply(e: Expression): Option[Expression] = e match {
      case _ if e.foldable => Some(e)
      case s: ScalarSubquery
          if !s.isCorrelated && s.joinCond.isEmpty && s.dataType.isInstanceOf[StringType] =>
        returnedConstant(s.plan)
      case _ => None
    }

    /**
     * Extracts the number of characters of every element of a list whose elements are all
     * constant strings. A NULL element has no length.
     */
    object CharLengths {
      def unapply(list: Seq[Expression]): Option[Seq[Option[Int]]] = {
        val constants = list.map {
          case e if e.dataType.isInstanceOf[StringType] => ConstantString.this.unapply(e)
          case _ => None
        }
        if (constants.forall(_.isDefined)) {
          Some(constants.map { c =>
            Option(c.get.eval().asInstanceOf[UTF8String]).map(_.numChars())
          })
        } else {
          None
        }
      }
    }

    /**
     * Returns the string literal that `query` returns as its only column, on its only row, if it
     * returns a row at all.
     */
    def returnedConstant(query: LogicalPlan): Option[Literal] = query.output match {
      case Seq(output) if isAtMostOneRow(query) => constantOutput(query, output.exprId)
      case _ => None
    }

    // The child of an operator that returns some of its child's rows unchanged.
    private object RowSubset {
      def unapply(plan: LogicalPlan): Option[LogicalPlan] = plan match {
        case SubqueryAlias(_, child) => Some(child)
        case WithCTE(child, _) => Some(child)
        case v: View => Some(v.child)
        case Filter(_, child) => Some(child)
        case s: Sort => Some(s.child)
        case GlobalLimit(_, child) => Some(child)
        case LocalLimit(_, child) => Some(child)
        case Distinct(child) => Some(child)
        case _ => None
      }
    }

    // Whether `plan` returns at most one row: a chain of projections and of operators that
    // return a subset of their child's rows, over a one-row relation.
    private def isAtMostOneRow(plan: LogicalPlan): Boolean = plan match {
      case _: OneRowRelation => true
      case Project(_, child) => isAtMostOneRow(child)
      case r: CTERelationRef if !r.recursive => cteDefs.get(r.cteId).exists(isAtMostOneRow)
      case RowSubset(child) => isAtMostOneRow(child)
      case _ => false
    }

    // The string literal that the output column `id` of `plan` holds, if it is a constant.
    private def constantOutput(plan: LogicalPlan, id: ExprId): Option[Literal] = plan match {
      case Project(projectList, child) =>
        projectList.find(_.exprId == id).flatMap {
          case Alias(c, _) if c.foldable && c.dataType.isInstanceOf[StringType] =>
            // A constant that fails to evaluate fails when the query runs, if it is reached at
            // all, and must not fail the analysis. The plan may be shared with other queries, so
            // a stateful expression is evaluated on a copy.
            try {
              Some(Literal(c.freshCopyIfContainsStatefulExpression().eval(), c.dataType))
            } catch {
              case NonFatal(_) => None
            }
          case a: Attribute => constantOutput(child, a.exprId)
          case Alias(a: Attribute, _) => constantOutput(child, a.exprId)
          // A view casts its columns to the types of its schema.
          case Alias(Cast(a: Attribute, _: StringType, _, _), _)
              if a.dataType.isInstanceOf[StringType] =>
            constantOutput(child, a.exprId)
          case _ => None
        }
      case r: CTERelationRef if !r.recursive =>
        for {
          defPlan <- cteDefs.get(r.cteId)
          index = r.output.indexWhere(_.exprId == id)
          if index >= 0 && index < defPlan.output.length
          constant <- constantOutput(defPlan, defPlan.output(index).exprId)
        } yield constant
      case RowSubset(child) => constantOutput(child, id)
      case _ => None
    }
  }

  private[sql] def singleNodePaddingForStringComparison(
      expression: Expression,
      padCharCol: Boolean,
      constantString: ConstantString): Expression =
    expression match {
      // String literal is treated as char type when it's compared to a char type column.
      // We should pad the shorter one to the longer length.
      case b @ BinaryComparison(e @ CharAttrOrOuterRef(attr, _), lit @ constantString(value)) =>
        padAttrLitCmp(e, attr.metadata, padCharCol, lit, value)
          .map { newChildren =>
            b.withNewChildren(newChildren)
          }
          .getOrElse(b)

      // Checks the char type column first, so that a subquery is not walked for nothing.
      case b @ BinaryComparison(lit, e @ CharAttrOrOuterRef(attr, _))
          if lit.foldable || lit.isInstanceOf[ScalarSubquery] =>
        lit match {
          case constantString(value) =>
            padAttrLitCmp(e, attr.metadata, padCharCol, lit, value)
              .map { newChildren =>
                b.withNewChildren(newChildren.reverse)
              }
              .getOrElse(b)
          case _ => b
        }

      // Each length stays aligned with the list element it came from. NULL elements have no
      // length: they can never match, so they are left untouched instead of being padded.
      case i @ In(e @ CharAttrOrOuterRef(_, c), constantString.CharLengths(literalCharLengths))
          if i.resolved =>
        val targetLen = (c.length +: literalCharLengths.flatten).max
        i.copy(
          value = addPadding(e, c.length, targetLen, alwaysPad = padCharCol),
          list = i.list.zip(literalCharLengths).map {
            case (lit, Some(charLength)) =>
              addPadding(lit, charLength, targetLen, alwaysPad = false)
            case (lit, None) => lit
          }
        )

      // `value IN (SELECT 'a')` is padded like `value IN ('a')`: pad the value, and the column
      // that the subquery returns, to the longer length.
      case i @ InSubquery(Seq(e @ CharAttrOrOuterRef(_, c)), query: ListQuery)
          if i.resolved && !query.isCorrelated && query.joinCond.isEmpty &&
            query.plan.output.length == 1 =>
        constantString.returnedConstant(query.plan)
          .flatMap(lit => Option(lit.value.asInstanceOf[UTF8String]))
          .map { str =>
            val litLen = str.numChars()
            val targetLen = math.max(c.length, litLen)
            val newPlan = if (targetLen > litLen) {
              val output = query.plan.output.head
              Project(
                Seq(Alias(createStringRPad(output, Literal(targetLen)), output.name)()),
                query.plan)
            } else {
              query.plan
            }
            i.copy(
              values = Seq(addPadding(e, c.length, targetLen, alwaysPad = padCharCol)),
              query = query.copy(plan = newPlan))
          }
          .getOrElse(i)

      // For char type column or inner field comparison, pad the shorter one to the longer length.
      case b @ BinaryComparison(e1 @ AttrOrOuterRef(left), e2 @ AttrOrOuterRef(right))
          // For the same attribute, they must be the same length and no padding is needed.
          if !left.semanticEquals(right) =>
        val outerRefs = (e1, e2) match {
          case (_: OuterReference, _: OuterReference) => Seq(left, right)
          case (_: OuterReference, _) => Seq(left)
          case (_, _: OuterReference) => Seq(right)
          case _ => Nil
        }
        val newChildren =
          CharVarcharUtils.addPaddingInStringComparison(Seq(left, right), padCharCol)
        if (outerRefs.nonEmpty) {
          b.withNewChildren(newChildren.map(_.transform {
            case a: Attribute if outerRefs.exists(_.semanticEquals(a)) => OuterReference(a)
          }))
        } else {
          b.withNewChildren(newChildren)
        }

      case i @ In(e @ AttrOrOuterRef(attr), list) if list.forall(_.isInstanceOf[Attribute]) =>
        val newChildren = CharVarcharUtils.addPaddingInStringComparison(
          attr +: list.map(_.asInstanceOf[Attribute]),
          padCharCol
        )
        if (e.isInstanceOf[OuterReference]) {
          i.copy(value = newChildren.head.transform {
            case a: Attribute if a.semanticEquals(attr) => OuterReference(a)
          }, list = newChildren.tail)
        } else {
          i.copy(value = newChildren.head, list = newChildren.tail)
        }

      case other => other
    }

  private def padAttrLitCmp(
      expr: Expression,
      metadata: Metadata,
      padCharCol: Boolean,
      lit: Expression,
      litValue: Expression): Option[Seq[Expression]] = {
    if (expr.dataType.isInstanceOf[StringType]) {
      CharVarcharUtils.getRawType(metadata).flatMap {
        case c: CharType =>
          val str = litValue.eval().asInstanceOf[UTF8String]
          if (str == null) {
            None
          } else {
            val stringLitLen = str.numChars()
            if (c.length < stringLitLen) {
              Some(Seq(createStringRPad(expr, Literal(stringLitLen)), lit))
            } else if (c.length > stringLitLen) {
              val paddedExpr = if (padCharCol) {
                createStringRPad(expr, Literal(c.length))
              } else {
                expr
              }
              Some(Seq(paddedExpr, createStringRPad(lit, Literal(c.length))))
            } else if (padCharCol) {
              Some(Seq(createStringRPad(expr, Literal(c.length)), lit))
            } else {
              None
            }
          }
        case _ => None
      }
    } else {
      None
    }
  }

  private def addPadding(
      expr: Expression,
      charLength: Int,
      targetLength: Int,
      alwaysPad: Boolean): Expression = {
    if (targetLength > charLength) {
      createStringRPad(expr, Literal(targetLength))
    } else if (alwaysPad) {
      createStringRPad(expr, Literal(charLength))
    } else expr
  }
}
