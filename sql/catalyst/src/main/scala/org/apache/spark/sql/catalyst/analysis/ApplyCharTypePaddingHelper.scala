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

import scala.collection.mutable
import scala.util.control.NonFatal

import org.apache.spark.sql.catalyst.expressions.{
  Alias,
  Attribute,
  BinaryComparison,
  CommonExpressionDef,
  CommonExpressionRef,
  Expression,
  ExprUtils,
  In,
  InSubquery,
  ListQuery,
  Literal,
  NamedExpression,
  Or,
  OuterReference,
  SubExprUtils,
  With
}
import org.apache.spark.sql.catalyst.expressions.aggregate.AggregateExpression
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, Project}
import org.apache.spark.sql.catalyst.trees.TreePattern.{BINARY_COMPARISON, IN, IN_SUBQUERY}
import org.apache.spark.sql.catalyst.util.CharVarcharUtils
import org.apache.spark.sql.catalyst.util.CharVarcharUtils.createStringRPad
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{CharType, DataType, Metadata, StringType, VarcharType}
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
    plan.resolveOperatorsUpWithSubqueriesAndPruning(
        _.containsAnyPattern(BINARY_COMPARISON, IN, IN_SUBQUERY)) {
      case operator =>
        operator.transformExpressionsUpWithPruning(
            _.containsAnyPattern(BINARY_COMPARISON, IN, IN_SUBQUERY)) {
          case e if !e.childrenResolved => e
          case withChildrenResolved =>
            singleNodePaddingForStringComparison(withChildrenResolved, padCharCol)
        }
    }
  }

  /**
   * Pads a string comparison with CHAR columns whose children are resolved.
   *
   * The padding refers to the columns of an outer query as often, and in the same order, as the
   * comparison does, see [[referToOuterColumnsOnce]].
   */
  private[sql] def singleNodePaddingForStringComparison(
      expression: Expression,
      padCharCol: Boolean): Expression = {
    referToOuterColumnsOnce(expression, padComparison(expression, padCharCol))
  }

  private def padComparison(
      expression: Expression,
      padCharCol: Boolean): Expression =
    expression match {
      // String literal is treated as char type when it's compared to a char type column.
      // We should pad the shorter one to the longer length.
      case b @ BinaryComparison(e @ AttrOrOuterRef(attr), lit) if lit.foldable =>
        padAttrLitCmp(e, attr.metadata, padCharCol, lit)
          .map { newChildren =>
            b.withNewChildren(newChildren)
          }
          .getOrElse(b)

      case b @ BinaryComparison(lit, e @ AttrOrOuterRef(attr)) if lit.foldable =>
        padAttrLitCmp(e, attr.metadata, padCharCol, lit)
          .map { newChildren =>
            b.withNewChildren(newChildren.reverse)
          }
          .getOrElse(b)

      // `value IN (e1, e2, ...)` returns what `value = e1 OR value = e2 OR ...` returns, and each
      // of these comparisons pads its sides on its own. The two `In` cases below pad the value
      // and all the elements to a common length, which is only right if all the elements are
      // padded the same way. If the list mixes elements that are padded in different ways, e.g. a
      // CHAR column and a STRING column that is not padded at all, split the IN into an OR of
      // INs whose elements are each padded the same way, so that the value is padded for the
      // elements of each IN on its own. `InWithMixedPadding` describes how the list is split, and
      // the TODO in `inElementPadding` lists the elements that are not padded yet. The legacy
      // config skips the split and leaves such an IN to the cases below, as before the split.
      case i @ InWithMixedPadding(groups)
          if !SQLConf.get.getConf(SQLConf.LEGACY_NO_CHAR_PADDING_IN_MIXED_IN_LIST) =>
        val unpaddedIns = groups.map { case (_, group) => i.copy(list = group) }
        val newIns = groups.zip(unpaddedIns).map { case ((padding, _), in) =>
          padding match {
            case PaddedLiteral => padInWithLiterals(in, padCharCol)
            case _: PaddedColumn => padInWithColumns(in, padCharCol)
            case NotPadded => in
          }
        }
        // Keep the IN as it is if none of the split INs pads anything, neither the value nor an
        // element.
        val padded = newIns.zip(unpaddedIns).exists { case (newIn, in) => !newIn.fastEquals(in) }
        if (padded) newIns.reduceLeft[Expression](Or(_, _)) else i

      case i @ In(AttrOrOuterRef(attr), list)
          if i.resolved && attr.dataType.isInstanceOf[StringType] && list.forall(_.foldable) =>
        padInWithLiterals(i, padCharCol)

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

      case i @ In(AttrOrOuterRef(_), list) if list.forall(_.isInstanceOf[Attribute]) =>
        padInWithColumns(i, padCharCol)

      // `(v1, v2, ...) IN (SELECT c1, c2, ...)` matches a row of the subquery whose columns each
      // equal the value at their position, so pad each column value and the column at its
      // position as `v = c` pads them.
      case i @ InSubquery(_, query: ListQuery) if i.resolved =>
        padInSubqueryWithColumns(i, query, padCharCol)

      case other => other
    }

  /**
   * Returns `padded`, the padding of the comparison `original`, rewritten to refer to the columns
   * of an outer query as often, and in the same order, as `original` does. The padding can refer
   * to such a column more than once: an IN that is split refers to its value once per IN, e.g.
   * `outer(c) IN (c5, s)` becomes `rpad(outer(c), 5) IN (c5) OR outer(c) IN (s)`, and the padding
   * of a struct refers to the struct once per field and in its NULL check. A subquery is named
   * after the outer references of its plan, e.g. `exists(c)`, so such a padding would rename an
   * unaliased subquery, and the outer references and the name would depend on whether the
   * comparison is padded before or after the outer references of the subquery are collected.
   *
   * So if the padding changes the outer references, each outer reference of `original`, or
   * aggregate over one, as [[SubExprUtils.getOuterReferences]] collects them, is defined once in a
   * [[With]] around the padding, in the order of `original`, and the padding refers to the
   * definitions instead. The optimizer inlines the definitions before it decorrelates subqueries,
   * see [[org.apache.spark.sql.catalyst.optimizer.RewriteWithExpression]].
   */
  private def referToOuterColumnsOnce(original: Expression, padded: Expression): Expression = {
    if ((padded eq original) || !SubExprUtils.containsOuter(original) ||
        SubExprUtils.getOuterReferences(padded) == SubExprUtils.getOuterReferences(original)) {
      padded
    } else {
      val defs = outerUnits(original).map(CommonExpressionDef(_))
      val defsByUnit = defs.groupBy(_.child.canonicalized)
      // A unit that `original` holds more than once has a definition for each time, and the
      // padding refers to them in turn, so that every definition is referred to.
      val uses = mutable.HashMap.empty[Expression, Int]
      def refer(e: Expression): Expression = e match {
        case unit if isOuterUnit(unit) =>
          defsByUnit.get(unit.canonicalized).map { unitDefs =>
            val use = uses.getOrElse(unit.canonicalized, 0)
            uses(unit.canonicalized) = use + 1
            new CommonExpressionRef(unitDefs(use % unitDefs.length))
          }.getOrElse(unit)
        case other => other.mapChildren(refer)
      }
      With(refer(padded), defs)
    }
  }

  // An outer reference, or an aggregate over outer references, which
  // `SubExprUtils.getOuterReferences` collects as a whole.
  private def isOuterUnit(e: Expression): Boolean = e match {
    case _: OuterReference => true
    case a: AggregateExpression => SubExprUtils.containsOuter(a)
    case _ => false
  }

  private def outerUnits(e: Expression): Seq[Expression] = {
    if (isOuterUnit(e)) Seq(e) else e.children.flatMap(outerUnits)
  }

  /**
   * Pads `value IN (list)` whose value is a CHAR column and whose elements are all foldable, as
   * the comparisons of the value with string literals pad it.
   */
  private def padInWithLiterals(i: In, padCharCol: Boolean): Expression = i.value match {
    case e @ AttrOrOuterRef(attr) =>
      CharVarcharUtils
        .getRawType(attr.metadata)
        .flatMap {
          case c: CharType =>
            // Compute the length of every list element in place, so that each length stays
            // aligned with the element it came from. NULL elements, and elements that fail to
            // evaluate, have no length: they can never match, so they are left untouched
            // instead of being padded.
            val literalCharLengths = i.list.map(literalCharLength)
            val targetLen = (c.length +: literalCharLengths.flatten).max
            Some(
              i.copy(
                value = addPadding(e, c.length, targetLen, alwaysPad = padCharCol),
                list = i.list.zip(literalCharLengths).map {
                  case (lit, Some(charLength)) =>
                    addPadding(lit, charLength, targetLen, alwaysPad = false)
                  case (lit, None) => lit
                }
              )
            )
          case _ => None
        }
        .getOrElse(i)
    case _ => i
  }

  /**
   * Pads `value IN (list)` whose value and elements are all columns, or fields of them, to the
   * common CHAR length of the value and the elements.
   */
  private def padInWithColumns(i: In, padCharCol: Boolean): Expression = i.value match {
    case e @ AttrOrOuterRef(attr) =>
      val newChildren = CharVarcharUtils.addPaddingInStringComparison(
        attr +: i.list.map(_.asInstanceOf[Attribute]),
        padCharCol
      )
      if (e.isInstanceOf[OuterReference]) {
        i.copy(value = newChildren.head.transform {
          case a: Attribute if a.semanticEquals(attr) => OuterReference(a)
        }, list = newChildren.tail)
      } else {
        i.copy(value = newChildren.head, list = newChildren.tail)
      }
    case _ => i
  }

  /**
   * Pads each value of `values IN (query)` that is a column, or an outer reference to one, and the
   * column that the subquery returns at the same position, as the comparison of the two columns
   * pads them: wherever both hold a CHAR type, as top-level columns or as fields or elements of
   * struct and array columns, their CHAR values are padded to the common length. A column of the
   * subquery is padded in a projection over its plan, which keeps the name and the position of
   * every column. The other values and columns are left as they are.
   *
   * TODO: A literal value compared with a CHAR column of the subquery is not padded, as a literal
   * value with an IN list of CHAR columns is not. A CHAR column compared with a scalar subquery
   * that returns a CHAR column, such as `c = (SELECT c8 FROM t LIMIT 1)`, is not padded either.
   */
  private def padInSubqueryWithColumns(
      i: InSubquery,
      query: ListQuery,
      padCharCol: Boolean): Expression = {
    val outputs = query.childOutputs
    val paddedPairs = i.values.zip(outputs).map {
      case (e @ AttrOrOuterRef(attr), output) if !attr.semanticEquals(output) =>
        val Seq(newValue, newOutput) =
          CharVarcharUtils.addPaddingInStringComparison(Seq(attr, output), padCharCol)
        val value = if (newValue eq attr) {
          e
        } else if (e.isInstanceOf[OuterReference]) {
          newValue.transform { case a: Attribute if a.semanticEquals(attr) => OuterReference(a) }
        } else {
          newValue
        }
        value -> newOutput
      case (value, output) => value -> output
    }
    val (newValues, newOutputs) = paddedPairs.unzip
    val outputsPadded = newOutputs.zip(outputs).exists { case (n, o) => n ne o }
    if (!outputsPadded && newValues.zip(i.values).forall { case (n, v) => n eq v }) {
      i
    } else {
      val newQuery = if (outputsPadded) {
        val projectList = newOutputs.zip(outputs).map {
          case (output: Attribute, _) => output
          case (padded, output) => Alias(padded, output.name)()
        } ++ query.plan.output.drop(outputs.length)
        query.withNewPlan(Project(projectList, query.plan))
      } else {
        query
      }
      i.copy(values = newValues, query = newQuery)
    }
  }

  // How an element of `value IN (list)` is padded in its comparison with the value.
  private sealed trait InElementPadding
  private case object NotPadded extends InElementPadding
  // A string literal compared with a CHAR value, padded like in an IN list of literals.
  private case object PaddedLiteral extends InElementPadding
  // A column whose type has CHAR, padded together with the columns of the same type, regardless
  // of the CHAR and VARCHAR lengths.
  private case class PaddedColumn(typeWithoutLengths: DataType) extends InElementPadding

  private def inElementPadding(valueIsChar: Boolean, element: Expression): InElementPadding =
    element match {
      case e if e.foldable => if (valueIsChar) PaddedLiteral else NotPadded
      case a: Attribute =>
        CharVarcharUtils.getRawType(a.metadata)
          .filter(_.existsRecursively(_.isInstanceOf[CharType]))
          .map { rawType =>
            PaddedColumn(rawType.transformRecursively {
              case _: CharType => CharType(0)
              case _: VarcharType => VarcharType(0)
            })
          }
          .getOrElse(NotPadded)
      // TODO: Pad outer references used as list elements the way their equalities with the value
      // pad them. They are compared unpadded for now. A literal value with a list of CHAR
      // columns is not padded either.
      case _ => NotPadded
    }

  /**
   * Matches `value IN (list)` whose elements are padded in different ways in their comparisons
   * with the value, and returns the lists of the INs to split it into, such that the elements of
   * each list are padded the same way, each with how its elements are padded.
   *
   * The INs are combined with OR, which evaluates them in order, and each IN evaluates its
   * elements in order until one matches. If every element can be evaluated on any row, the
   * elements are grouped by how they are padded, so that e.g. all the string literals stay in one
   * IN. Otherwise grouping could evaluate an element that can fail, or is non-deterministic,
   * before an element written ahead of it that matches, so the list is split into its runs of
   * consecutive elements that are padded the same way, in the order written.
   */
  private object InWithMixedPadding {
    def unapply(in: In): Option[Seq[(InElementPadding, Seq[Expression])]] = in.value match {
      // A list of only constants is padded the same way, so do not parse any raw type for it.
      case AttrOrOuterRef(attr) if in.resolved && !in.list.forall(_.foldable) =>
        // Parse the raw type of the value once, not once per element.
        CharVarcharUtils.getRawType(attr.metadata).flatMap { valueRawType =>
          val valueIsChar = valueRawType.isInstanceOf[CharType]
          val paddings = in.list.map(inElementPadding(valueIsChar, _))
          val distinctPaddings = paddings.distinct
          if (distinctPaddings.length <= 1) {
            None
          } else if (in.list.forall(ExprUtils.canEvaluateUnconditionally)) {
            Some(distinctPaddings.map { padding =>
              padding -> in.list.zip(paddings).collect { case (e, p) if p == padding => e }
            })
          } else {
            val runs = in.list.zip(paddings)
              .foldRight(List.empty[(InElementPadding, List[Expression])]) {
                case ((element, padding), (p, run) :: rest) if p == padding =>
                  (p, element :: run) :: rest
                case ((element, padding), rest) => (padding, element :: Nil) :: rest
              }
            Some(runs)
          }
        }
      case _ => None
    }
  }

  /**
   * Returns the length of a foldable string expression compared with a CHAR column, or `None` if
   * it is NULL or fails to evaluate. A foldable expression that fails, such as
   * `element_at(array('a'), 10)` with ANSI mode on, must not fail the analysis: constant folding
   * raises its error outside a conditional branch, but leaves it to execution inside one, which
   * may never be taken, and an operation that only analyzes the query never evaluates it. Such an
   * expression can never match, so it does not need to be padded.
   */
  private def literalCharLength(lit: Expression): Option[Int] = {
    try {
      Option(lit.eval().asInstanceOf[UTF8String]).map(_.numChars())
    } catch {
      case NonFatal(_) => None
    }
  }

  private def padAttrLitCmp(
      expr: Expression,
      metadata: Metadata,
      padCharCol: Boolean,
      lit: Expression): Option[Seq[Expression]] = {
    if (expr.dataType.isInstanceOf[StringType]) {
      CharVarcharUtils.getRawType(metadata).flatMap {
        case c: CharType =>
          literalCharLength(lit).flatMap { stringLitLen =>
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
