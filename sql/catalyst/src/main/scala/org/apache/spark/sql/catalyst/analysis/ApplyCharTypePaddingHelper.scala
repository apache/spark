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
  Expression,
  ExprUtils,
  GroupedRowField,
  In,
  InSet,
  InSubquery,
  ListQuery,
  Literal,
  NamedExpression,
  Or,
  OuterReference,
  ScalarSubquery
}
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, Project}
import org.apache.spark.sql.catalyst.trees.TreePattern.{BINARY_COMPARISON, IN, IN_SUBQUERY, INSET}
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

  /**
   * A scalar subquery of one CHAR column, with the metadata of that column. Only a CHAR column
   * itself: padding a struct or an array would read the subquery once for each of its fields.
   */
  object CharScalarSubquery {
    def unapply(e: Expression): Option[Metadata] = e match {
      case s: ScalarSubquery if s.resolved && s.plan.output.length == 1 &&
          isCharType(s.plan.output.head.metadata) =>
        Some(s.plan.output.head.metadata)
      case _ => None
    }
  }

  private def isCharType(metadata: Metadata): Boolean =
    CharVarcharUtils.getRawType(metadata).exists(_.isInstanceOf[CharType])

  /** An operand of a comparison with a raw type: a column or a scalar subquery of one. */
  object CharOperand {
    def unapply(e: Expression): Option[Metadata] = e match {
      case AttrOrOuterRef(attr) => Some(attr.metadata)
      case CharScalarSubquery(metadata) => Some(metadata)
      case _ => None
    }
  }

  /**
   * The column or the constant that a field of a row value an aggregate groups by stands for,
   * which ROLLUP, CUBE and GROUPING SETS read from the grouping expression too.
   */
  private object GroupedRowFieldOperand {
    def unapply(e: Expression): Option[Expression] = e match {
      case GroupedRowField(a: Attribute, _) => Some(a)
      case GroupedRowField(constant, _) if constant.foldable => Some(constant)
      case _ => None
    }
  }

  private[sql] def readSidePadding(
      relation: LogicalPlan,
      cleanedRelation: () => LogicalPlan,
      pad: Attribute => Expression = CharVarcharUtils.addPaddingForScan)
      : (LogicalPlan, Seq[(Attribute, Attribute)]) = {
    val projectList = relation.output.map { attr =>
      pad(attr) match {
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
        _.containsAnyPattern(BINARY_COMPARISON, IN, IN_SUBQUERY, INSET)) {
      case operator =>
        operator.transformExpressionsUpWithPruning(
            _.containsAnyPattern(BINARY_COMPARISON, IN, IN_SUBQUERY, INSET)) {
          case e if !e.childrenResolved => e
          case withChildrenResolved =>
            singleNodePaddingForStringComparison(withChildrenResolved, padCharCol)
        }
    }
  }

  private[sql] def singleNodePaddingForStringComparison(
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

      // A field of a row value that an aggregate groups by, which reads its column or constant
      // from the grouping expression (see `GroupedRowField`), is padded as a comparison of the
      // column or constant is.
      case b @ BinaryComparison(left, right)
          if Seq(left, right).exists(GroupedRowFieldOperand.unapply(_).isDefined) =>
        val operands = Seq(left, right).map {
          case GroupedRowFieldOperand(operand) => operand
          case other => other
        }
        val unpadded = b.withNewChildren(operands)
        singleNodePaddingForStringComparison(unpadded, padCharCol) match {
          case padded: BinaryComparison if !padded.fastEquals(unpadded) =>
            padded.withNewChildren(padded.children.zip(Seq(left, right)).map {
              case (child, field @ GroupedRowFieldOperand(operand)) =>
                child.transformUp { case e if e.semanticEquals(operand) => field }
              case (child, _) => child
            })
          case _ => b
        }

      // `value IN (e1, e2, ...)` returns what `value = e1 OR value = e2 OR ...` returns, and each
      // of these comparisons pads its sides on its own. The two `In` cases below pad the value
      // and all the elements to a common length, which is only right if all the elements are
      // padded the same way. If the list mixes elements that are padded in different ways, e.g. a
      // CHAR column and a STRING column that is not padded at all, split the IN into an OR of
      // INs whose elements are each padded the same way, so that the value is padded for the
      // elements of each IN on its own. `InWithMixedPadding` describes how the list is split, and
      // the TODO in `inElementPadding` lists the elements that are not padded yet.
      case i @ InWithMixedPadding(groups) =>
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

      // Such as the guard that PIVOT builds over its listed values.
      case i @ InSet(AttrOrOuterRef(attr), _)
          if i.resolved && attr.dataType.isInstanceOf[StringType] =>
        padInSetWithLiterals(i, padCharCol)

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

      // Like the cases above, for a scalar subquery of a CHAR column compared with a string
      // literal, a column, or another scalar subquery.
      // Unlike the cases above, these don't truncate values longer than their CHAR length.
      // A comparison of types that don't match is left to CheckAnalysis.
      // As in ConstantFolding, a constant that fails to evaluate, such as one in a branch that is
      // never evaluated, is left to the evaluation of the query.
      // LEGACY_NO_CHAR_PADDING_IN_SUBQUERY_COMPARISONS turns off these cases, and the padding of
      // the values of an IN subquery that are not columns.
      case b @ BinaryComparison(e @ CharScalarSubquery(metadata), lit)
          if padSubqueryComparisons && b.resolved && lit.foldable =>
        padAttrLitCmp(e, metadata, padCharCol, lit, truncate = false)
          .map(b.withNewChildren)
          .getOrElse(b)

      case b @ BinaryComparison(lit, e @ CharScalarSubquery(metadata))
          if padSubqueryComparisons && b.resolved && lit.foldable =>
        padAttrLitCmp(e, metadata, padCharCol, lit, truncate = false)
          .map(newChildren => b.withNewChildren(newChildren.reverse))
          .getOrElse(b)

      case b @ BinaryComparison(e1 @ CharOperand(m1), e2 @ CharOperand(m2))
          if padSubqueryComparisons && b.resolved &&
            (e1.isInstanceOf[ScalarSubquery] || e2.isInstanceOf[ScalarSubquery]) =>
        b.withNewChildren(CharVarcharUtils.addPaddingInStringComparison(
          Seq(e1, e2), Seq(m1, m2).map(CharVarcharUtils.getRawType), padCharCol, truncate = false))

      case i @ In(CharScalarSubquery(metadata), list)
          if padSubqueryComparisons && i.resolved && list.forall(_.foldable) =>
        CharVarcharUtils.getRawType(metadata).collect {
          case c: CharType =>
            padInList(i, c, list.map(literalCharLength), padCharCol, truncate = false)
        }.getOrElse(i)

      // `(v1, v2, ...) IN (SELECT c1, c2, ...)` matches a row of the subquery whose columns each
      // equal the value at their position, so pad each column value and the column at its
      // position as `v = c` pads them. Then pad the other values, string literals and scalar
      // subqueries of a CHAR column, unless LEGACY_NO_CHAR_PADDING_IN_SUBQUERY_COMPARISONS is set.
      case i @ InSubquery(_, query: ListQuery) if i.resolved =>
        padInSubqueryWithColumns(i, query, padCharCol) match {
          case padded: InSubquery if padSubqueryComparisons =>
            padInSubqueryWithOtherValues(padded, padCharCol)
          case padded => padded
        }

      case other => other
    }

  private def padSubqueryComparisons: Boolean =
    !SQLConf.get.getConf(SQLConf.LEGACY_NO_CHAR_PADDING_IN_SUBQUERY_COMPARISONS)

  /**
   * Pads each value of an IN subquery that is a scalar subquery of a CHAR column or a string
   * literal, and the CHAR column of the subquery it is compared with, as a comparison with a
   * column pads them, but without truncating values longer than their CHAR length, as read-side
   * padding keeps them. [[padInSubqueryWithColumns]] pads the values that are columns. The
   * columns are padded in a Project over the subquery, without the raw type, so that they are
   * padded only once.
   */
  private def padInSubqueryWithOtherValues(i: InSubquery, padCharCol: Boolean): InSubquery = {
    val padded = i.values.zip(i.query.childOutputs).map {
      case (value @ CharScalarSubquery(metadata), col) =>
        val Seq(newValue, newCol) = CharVarcharUtils.addPaddingInStringComparison(
          Seq(value, col),
          Seq(CharVarcharUtils.getRawType(metadata), CharVarcharUtils.getRawType(col.metadata)),
          padCharCol,
          truncate = false)
        (newValue, Some(newCol).filterNot(_ eq col))
      case (lit, col) if lit.dataType.isInstanceOf[StringType] && lit.foldable =>
        padAttrLitCmp(col, col.metadata, padCharCol, lit, truncate = false)
          .map { case Seq(newCol, newLit) => (newLit, Some(newCol).filterNot(_ eq col)) }
          .getOrElse((lit, None))
      case (value, _) => (value, None)
    }
    if (padded.forall(_._2.isEmpty)) {
      i.copy(values = padded.map(_._1))
    } else {
      val plan = i.query.plan
      // The plan can have more columns than values after de-correlation.
      val projectList = plan.output.zipWithIndex.map { case (col, idx) =>
        padded.lift(idx).flatMap(_._2).map { newCol =>
          Alias(newCol, col.name)(
            qualifier = col.qualifier,
            explicitMetadata = Some(CharVarcharUtils.cleanMetadata(col.metadata)))
        }.getOrElse(col)
      }
      i.copy(values = padded.map(_._1), query = i.query.withNewPlan(Project(projectList, plan)))
    }
  }

  /**
   * Pads a CHAR value compared with a list of constants, and the constants, to the longest of
   * their lengths. `literalCharLengths` has the length of every list element, in the order of the
   * list, as `literalCharLength` returns it: NULL elements, and elements that fail to evaluate,
   * have no length. They can never match, so they are left untouched instead of being padded.
   * With `truncate = false`, the value is padded like read-side padding, which keeps longer
   * values.
   */
  private def padInList(
      i: In,
      c: CharType,
      literalCharLengths: Seq[Option[Int]],
      padCharCol: Boolean,
      truncate: Boolean = true): In = {
    val targetLen = (c.length +: literalCharLengths.flatten).max
    val newValue = if (truncate) {
      addPadding(i.value, c.length, targetLen, alwaysPad = padCharCol)
    } else if (targetLen > c.length || padCharCol) {
      CharVarcharUtils.createReadSidePadding(i.value, CharType(targetLen, c.collation))
    } else {
      i.value
    }
    i.copy(
      value = newValue,
      list = i.list.zip(literalCharLengths).map {
        case (lit, Some(charLength)) => addPadding(lit, charLength, targetLen, alwaysPad = false)
        case (lit, None) => lit
      })
  }

  /**
   * Pads `value IN (list)` whose value is a CHAR column and whose elements are all foldable, as
   * the comparisons of the value with string literals pad it.
   */
  private def padInWithLiterals(i: In, padCharCol: Boolean): Expression = i.value match {
    case AttrOrOuterRef(attr) =>
      CharVarcharUtils.getRawType(attr.metadata).collect {
        case c: CharType => padInList(i, c, i.list.map(literalCharLength), padCharCol)
      }.getOrElse(i)
    case _ => i
  }

  /** Pads `value INSET (values)` whose value is a CHAR column as [[padInWithLiterals]] does. */
  private def padInSetWithLiterals(i: InSet, padCharCol: Boolean): Expression = i.child match {
    case e @ AttrOrOuterRef(attr) =>
      CharVarcharUtils
        .getRawType(attr.metadata)
        .collect {
          case c: CharType =>
            val lengths = i.hset.toSeq.collect { case s: UTF8String => s.numChars() }
            val targetLen = (c.length +: lengths).max
            i.copy(
              child = addPadding(e, c.length, targetLen, alwaysPad = padCharCol),
              hset = i.hset.map {
                case s: UTF8String if s.numChars() < targetLen =>
                  createStringRPad(Literal(s, e.dataType), Literal(targetLen)).eval()
                case other => other
              })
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
   * [[padInSubqueryWithOtherValues]] pads the values that are string literals or scalar subqueries.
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
      // TODO: Pad outer references and scalar subqueries used as list elements the way their
      // equalities with the value pad them. They are compared unpadded for now. A literal value
      // with a list of CHAR columns is not padded either.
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
      lit: Expression,
      truncate: Boolean = true): Option[Seq[Expression]] = {
    if (expr.dataType.isInstanceOf[StringType]) {
      CharVarcharUtils.getRawType(metadata).flatMap {
        case c: CharType =>
          // The literal is never longer than the length it is padded to.
          def padExpr(length: Int): Expression = if (truncate) {
            createStringRPad(expr, Literal(length))
          } else {
            CharVarcharUtils.createReadSidePadding(expr, CharType(length, c.collation))
          }
          literalCharLength(lit).flatMap { stringLitLen =>
            if (c.length < stringLitLen) {
              Some(Seq(padExpr(stringLitLen), lit))
            } else if (c.length > stringLitLen) {
              val paddedExpr = if (padCharCol) padExpr(c.length) else expr
              Some(Seq(paddedExpr, createStringRPad(lit, Literal(c.length))))
            } else if (padCharCol) {
              Some(Seq(padExpr(c.length), lit))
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
