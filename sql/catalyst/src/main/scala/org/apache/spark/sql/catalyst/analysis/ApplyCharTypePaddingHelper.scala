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
  ArrayTransform,
  Attribute,
  BinaryComparison,
  Cast,
  CreateArray,
  EqualNullSafe,
  EqualTo,
  Expression,
  ExprId,
  ExprUtils,
  GroupedRowField,
  If,
  In,
  InSet,
  InSubquery,
  ListQuery,
  Literal,
  NamedExpression,
  Not,
  Or,
  OuterReference,
  ScalarSubquery,
  Size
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
import org.apache.spark.sql.catalyst.trees.TreePattern.{BINARY_COMPARISON, IN, IN_SUBQUERY, INSET}
import org.apache.spark.sql.catalyst.util.{ArrayData, CharVarcharReadMode, CharVarcharUtils}
import org.apache.spark.sql.catalyst.util.CharVarcharUtils.createStringRPad
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{
  ArrayType,
  CharType,
  DataType,
  StringHelper,
  StringType,
  StructType,
  VarcharType
}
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

  /**
   * Returns whether string comparisons with CHAR columns also pad a CHAR column to its own length
   * when the CHAR column or string literal it is compared with is not longer, or `None` if they
   * are not padded at all. A CHAR column compared with a longer CHAR column or string literal is
   * padded to that length either way.
   */
  private[sql] def stringComparisonPadCharCol(conf: SQLConf): Option[Boolean] = {
    if (conf.charVarcharAsString && !conf.charVarcharStandardSemantics) {
      None
    } else {
      Some(CharVarcharReadMode.fromConf(conf).isEmpty &&
        !conf.getConf(SQLConf.LEGACY_NO_CHAR_PADDING_IN_PREDICATE))
    }
  }

  /**
   * Pads the string comparisons in `plan`. The CTE definitions that constant subqueries read are
   * looked up in `statement`, the whole plan that `plan` is part of, as a `WithCTE` can sit above
   * a command whose conditions are padded on their own.
   */
  private[sql] def paddingForStringComparison(
      plan: LogicalPlan,
      padCharCol: Boolean,
      statement: Option[LogicalPlan] = None): LogicalPlan = {
    val constantString = new ConstantString(statement.getOrElse(plan))
    plan.resolveOperatorsUpWithSubqueriesAndPruning(
        _.containsAnyPattern(BINARY_COMPARISON, IN, IN_SUBQUERY, INSET)) {
      case operator =>
        operator.transformExpressionsUpWithPruning(
            _.containsAnyPattern(BINARY_COMPARISON, IN, IN_SUBQUERY, INSET)) {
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
   * `(SELECT v FROM cte)` where `cte` is `SELECT 'a' AS v`. Such a subquery returns that
   * constant, or NULL when it returns no row, which compares the same padded or not, so a
   * comparison with it is padded as a comparison with the constant is, whether the optimizer
   * later inlines the subquery or keeps it. A subquery that returns a table column is compared
   * without padding, as a direct comparison with a STRING column is, even when that column is
   * of char type.
   *
   * TODO: Other subqueries, e.g. a UNION ALL of constants, a constant over a relation or an
   * aggregate, and expressions over a constant subquery, e.g. `upper((SELECT 'a'))`, are not
   * recognized and stay unpadded.
   */
  private[sql] class ConstantString(plan: LogicalPlan) {
    private lazy val cteDefs: Map[Long, LogicalPlan] =
      plan.collectWithSubqueries { case d: CTERelationDef => d.id -> d.child }.toMap

    /**
     * Whether `e` has a shape that `unapply` may recognize. It is checked before the char type of
     * the column compared with `e` is parsed, so it must admit every form `unapply` recognizes.
     */
    def isCandidate(e: Expression): Boolean = e.foldable || e.isInstanceOf[ScalarSubquery]

    def unapply(e: Expression): Option[Expression] = e match {
      case _ if e.foldable => Some(e)
      case s: ScalarSubquery
          if !s.isCorrelated && s.joinCond.isEmpty && s.dataType.isInstanceOf[StringType] =>
        returnedConstant(s.plan)
      case _ => None
    }

    // The constant that each subquery plan returns, so that each is evaluated only once.
    private val returnedConstants = new java.util.IdentityHashMap[LogicalPlan, Option[Literal]]

    /** The length of a constant string, or `None` if it is NULL or fails to evaluate. */
    def charLength(e: Expression): Option[Int] = unapply(e).flatMap(literalCharLength)

    /**
     * Returns the string literal that `query` returns as its only column, on its only row, if it
     * returns a row at all.
     */
    def returnedConstant(query: LogicalPlan): Option[Literal] = {
      if (!returnedConstants.containsKey(query)) {
        returnedConstants.put(query, query.output match {
          case Seq(output) if isAtMostOneRow(query) => constantOutput(query, output.exprId)
          case _ => None
        })
      }
      returnedConstants.get(query)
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
          // A view casts its columns to the types of its schema. A cast to CHAR or VARCHAR can
          // change the value, so only a cast to plain STRING is followed.
          case Alias(Cast(a: Attribute, target: StringType, _, _), _)
              if StringHelper.isPlainString(target) && a.dataType.isInstanceOf[StringType] =>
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

  /**
   * Pads a string comparison with CHAR columns whose children are resolved. `constantString`
   * recognizes the constants that a CHAR column is compared with.
   *
   * Two columns of the same type compared with each other, or a column value of an IN subquery
   * and the column of the same type that the subquery returns at its position, are padded only if
   * `padCharCol` is true and they have different expression IDs: a column compared with itself
   * needs no padding.
   */
  private[sql] def singleNodePaddingForStringComparison(
      expression: Expression,
      padCharCol: Boolean,
      constantString: ConstantString): Expression = {
    val nestedComparison = new NestedComparisonPadding(padCharCol)
    val inWithMixedPadding = new InWithMixedPadding(constantString, nestedComparison)
    expression match {
      // A row value, struct or array with CHAR fields that is compared with a constant, or with a
      // row value or array built from columns, such as `(c, 1) <=> ('a', 1)`, `array(c) =
      // array('a')` or `s = named_struct('f', 'a')`, is padded field by field, as the comparisons
      // of its fields on their own pad them. Comparisons of columns only are padded by the cases
      // for columns below. `nestedComparison.InList` pads such an IN.
      case nestedComparison.Comparison(padded) => padded

      // String literal is treated as char type when it's compared to a char type column.
      // We should pad the shorter one to the longer length.
      // The char type of the column is checked before the constant is extracted, so that a
      // subquery compared with a column of another type is not walked. No later case matches a
      // comparison whose other operand is not a column.
      case b @ BinaryComparison(e @ AttrOrOuterRef(attr), lit) if constantString.isCandidate(lit) =>
        charTypeOf(attr)
          .flatMap(padAttrLitCmp(e, _, padCharCol, lit, constantString))
          .map { newChildren =>
            b.withNewChildren(newChildren)
          }
          .getOrElse(b)

      case b @ BinaryComparison(lit, e @ AttrOrOuterRef(attr)) if constantString.isCandidate(lit) =>
        charTypeOf(attr)
          .flatMap(padAttrLitCmp(e, _, padCharCol, lit, constantString))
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
        singleNodePaddingForStringComparison(unpadded, padCharCol, constantString) match {
          case padded: BinaryComparison if !padded.fastEquals(unpadded) =>
            padded.withNewChildren(padded.children.zip(Seq(left, right)).map {
              case (child, field @ GroupedRowFieldOperand(operand)) =>
                child.transformUp { case e if e.semanticEquals(operand) => field }
              case (child, _) => child
            })
          case _ => b
        }

      // `value IN (e1, e2, ...)` returns what `value = e1 OR value = e2 OR ...` returns, and each
      // of these comparisons pads its sides on its own. The `In` cases after this one pad the value
      // and all the elements to a common length, which is only right if all the elements are
      // padded the same way. If the list mixes elements that are padded in different ways, e.g. a
      // CHAR column and a STRING column that is not padded at all, split the IN into an OR of
      // INs whose elements are each padded the same way, so that the value is padded for the
      // elements of each IN on its own. `InWithMixedPadding` describes how the list is split, and
      // the TODO in `inElementPadding` lists the elements that are not padded yet. The legacy
      // config skips the split and leaves such an IN to the cases below, as before the split.
      case i @ inWithMixedPadding(valueCharType, groups)
          if !SQLConf.get.getConf(SQLConf.LEGACY_NO_CHAR_PADDING_IN_MIXED_IN_LIST) =>
        val unpaddedIns = groups.map { case (_, group) => i.copy(list = group) }
        val newIns = groups.zip(unpaddedIns).map { case ((padding, _), in) =>
          padding match {
            case PaddedLiteral if valueCharType.isEmpty => nestedComparison.padIn(in).getOrElse(in)
            case PaddedLiteral => padInWithLiterals(in, padCharCol, constantString, valueCharType)
            case _: PaddedColumn => padInWithColumns(in, padCharCol)
            case _: PaddedNested => nestedComparison.padIn(in).getOrElse(in)
            case NotPadded => in
          }
        }
        // Keep the IN as it is if none of the split INs pads anything, neither the value nor an
        // element.
        val padded = newIns.zip(unpaddedIns).exists { case (newIn, in) => !newIn.fastEquals(in) }
        if (padded) newIns.reduceLeft[Expression](Or(_, _)) else i

      // After the split above, so that the elements of the IN are padded the same way.
      case nestedComparison.InList(padded) => padded

      case i @ In(AttrOrOuterRef(attr), list)
          if i.resolved && attr.dataType.isInstanceOf[StringType] && list.forall(_.foldable) =>
        padInWithLiterals(i, padCharCol, constantString)

      // A list of string literals and subqueries that return constant strings.
      case i @ In(AttrOrOuterRef(attr), list)
          if i.resolved && attr.dataType.isInstanceOf[StringType] &&
            list.forall(constantString.isCandidate) =>
        charTypeOf(attr)
          .filter(_ => list.forall(constantString.unapply(_).isDefined))
          .map(c => padInWithLiterals(i, padCharCol, constantString, Some(c)))
          .getOrElse(i)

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

      // A subquery that returns a constant string is padded as an IN list of that literal, and
      // one that returns columns as an IN list of those columns.
      case i @ InSubquery(_, query: ListQuery) if i.resolved =>
        padInSubqueryWithConstant(i, query, padCharCol, constantString)
          .getOrElse(padInSubqueryWithColumns(i, query, padCharCol))

      case other => other
    }
  }

  /**
   * Pads `value IN (list)` whose value is a CHAR column and whose elements are all foldable, or
   * subqueries that return a constant string, as the comparisons of the value with string
   * literals pad it.
   */
  private def padInWithLiterals(
      i: In,
      padCharCol: Boolean,
      constantString: ConstantString,
      parsedCharType: Option[CharType] = None): Expression = i.value match {
    case e @ AttrOrOuterRef(attr) =>
      parsedCharType
        .orElse(CharVarcharUtils.getRawType(attr.metadata))
        .flatMap {
          case c: CharType =>
            // Compute the length of every list element in place, so that each length stays
            // aligned with the element it came from. NULL elements, and elements that fail to
            // evaluate, have no length: they can never match, so they are left untouched
            // instead of being padded.
            val literalCharLengths = i.list.map(constantString.charLength)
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
   * Pads `value IN (SELECT 'a')` like `value IN ('a')`: the value, and the column that the
   * uncorrelated subquery returns, to the longer length. Returns None if the value is not a char
   * type column or the subquery does not return a non-NULL constant string.
   */
  private def padInSubqueryWithConstant(
      i: InSubquery,
      query: ListQuery,
      padCharCol: Boolean,
      constantString: ConstantString): Option[Expression] = i.values match {
    case Seq(e @ AttrOrOuterRef(attr))
        if !query.isCorrelated && query.joinCond.isEmpty && query.plan.output.length == 1 =>
      charTypeOf(attr)
        .flatMap(c => constantString.returnedConstant(query.plan).map(c -> _))
        .flatMap { case (c, lit) => Option(lit.value.asInstanceOf[UTF8String]).map(c -> _) }
        .map { case (c, str) =>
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
    case _ => None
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
  // A row value or array built from columns, compared with a struct or array column, padded at
  // the CHAR positions that its comparison with the value pads.
  private case class PaddedNested(positions: DataType) extends InElementPadding

  private def inElementPadding(
      valueIsChar: Boolean,
      valueHasNestedChar: Boolean,
      element: Expression,
      constantString: ConstantString): InElementPadding =
    element match {
      case e if e.foldable => if (valueIsChar || valueHasNestedChar) PaddedLiteral else NotPadded
      case e
          if valueIsChar && constantString.isCandidate(e) && constantString.unapply(e).isDefined =>
        PaddedLiteral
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
   * each list are padded the same way, each with how its elements are padded, together with the
   * char type of the value if it has one. [[groupInElements]] keeps the order of evaluation, and
   * keeps e.g. all the string literals in one IN where it can.
   */
  private class InWithMixedPadding(
      constantString: ConstantString,
      nestedComparison: NestedComparisonPadding) {
    private type Groups = Seq[(InElementPadding, Seq[Expression])]

    def unapply(in: In): Option[(Option[CharType], Groups)] = in.value match {
      // A list of only constants is padded the same way, so do not parse any raw type for it.
      case AttrOrOuterRef(attr) if in.resolved && !in.list.forall(_.foldable) =>
        // Parse the raw type of the value once, not once per element.
        CharVarcharUtils.getRawType(attr.metadata).flatMap { valueRawType =>
          val valueCharType = Some(valueRawType).collect { case c: CharType => c }
          val valueIsChar = valueCharType.isDefined
          // The constants compared with a struct or array value with CHAR fields are padded as
          // the value is compared with a list of only constants.
          val valueHasNestedChar = nestedComparison.enabled &&
            NestedComparisonPadding.isNestedType(valueRawType) &&
            valueRawType.existsRecursively(_.isInstanceOf[CharType])
          val paddings = in.list.map { element =>
            inElementPadding(valueIsChar, valueHasNestedChar, element, constantString) match {
              case NotPadded if valueHasNestedChar && AttrOrOuterRef.unapply(element).isEmpty =>
                nestedComparison.paddedPositions(in.value, element)
                  .map(PaddedNested)
                  .getOrElse(NotPadded)
              case padding => padding
            }
          }
          groupInElements(in.list, paddings).map(valueCharType -> _)
        }
      case _ => None
    }
  }

  /**
   * Groups the elements of an IN list by the keys that say how each element is padded, if they
   * are not all padded the same way. The INs of the groups are combined with OR, which evaluates
   * them in order, and each IN evaluates its elements in order until one matches. If every element
   * can be evaluated on any row, the elements are grouped by key. Otherwise grouping could
   * evaluate an element that can fail, or is non-deterministic, before an element written ahead
   * of it that matches, so the list is split into its runs of consecutive elements with the same
   * key, in the order written.
   */
  private def groupInElements[K](
      list: Seq[Expression],
      keys: Seq[K]): Option[Seq[(K, Seq[Expression])]] = {
    val distinctKeys = keys.distinct
    if (distinctKeys.length <= 1) {
      None
    } else if (list.forall(ExprUtils.canEvaluateUnconditionally)) {
      Some(distinctKeys.map { key =>
        key -> list.zip(keys).collect { case (e, k) if k == key => e }
      })
    } else {
      Some(list.zip(keys).foldRight(List.empty[(K, List[Expression])]) {
        case ((element, key), (k, run) :: rest) if k == key => (k, element :: run) :: rest
        case ((element, key), rest) => (key, element :: Nil) :: rest
      })
    }
  }

  private object NestedComparisonPadding {
    /** Whether the type is a struct or an array, which can hold CHAR fields. */
    def isNestedType(dataType: DataType): Boolean =
      dataType.isInstanceOf[StructType] || dataType.isInstanceOf[ArrayType]

    def isColumn(expression: Expression): Boolean = AttrOrOuterRef.unapply(expression).isDefined
  }

  /**
   * Matches a comparison of struct or array values that are not all columns, and returns it with
   * the CHAR fields of the values padded (see [[CharVarcharUtils.addPaddingInNestedComparison]]),
   * or None if no field needs padding.
   */
  private class NestedComparisonPadding(padCharCol: Boolean) {
    import NestedComparisonPadding._

    lazy val enabled: Boolean =
      !SQLConf.get.getConf(SQLConf.LEGACY_NO_CHAR_PADDING_IN_NESTED_COMPARISON)

    object Comparison {
      def unapply(e: Expression): Option[Expression] = e match {
        case b @ BinaryComparison(left, right) if b.resolved =>
          pad(Seq(left, right)).map(withArraySizeCheck(b, _))
        case _ => None
      }
    }

    object InList {
      def unapply(e: Expression): Option[Expression] = e match {
        case i: In if i.resolved && isNestedComparison(i.value +: i.list) =>
          splitIn(i).orElse(padIn(i))
        case _ => None
      }
    }

    /**
     * Splits `value IN (list)` whose elements need different padding into an OR of INs, as
     * [[InWithMixedPadding]] splits one whose value is a column, so that each IN pads the value
     * for its own elements. The elements are grouped by the positions that their comparisons with
     * the value pad: for example, in `(c, i) IN (('a', 1), (s, 2))` with a STRING column `s`, the
     * comparison with `('a', 1)` pads `c` and the one with `(s, 2)` does not, which would otherwise
     * leave the whole list unpadded. The legacy config of [[InWithMixedPadding]] skips the split.
     * Returns None if the IN is not split, or if no split IN pads anything.
     */
    private def splitIn(i: In): Option[Expression] = {
      // Each split IN evaluates the value, so a value that is not deterministic, such as
      // `(c, rand())`, is not split.
      // TODO: Split it over a value that is evaluated once, so that its list is padded too.
      if (SQLConf.get.getConf(SQLConf.LEGACY_NO_CHAR_PADDING_IN_MIXED_IN_LIST) ||
          !i.value.deterministic) {
        None
      } else {
        val layouts = i.list.map(paddedPositions(i.value, _))
        groupInElements(i.list, layouts).flatMap { groups =>
          val ins = groups.map { case (_, group) => i.copy(list = group) }
          val newIns = ins.map(in => padIn(in).getOrElse(in))
          if (newIns.zip(ins).forall { case (newIn, in) => newIn eq in }) {
            None
          } else {
            Some(newIns.reduceLeft[Expression](Or(_, _)))
          }
        }
      }
    }

    /**
     * The CHAR positions that the comparison of `value` with `element` pads, without the CHAR
     * lengths, or None if it pads none.
     */
    def paddedPositions(value: Expression, element: Expression): Option[DataType] =
      CharVarcharUtils.nestedComparisonCharType(Seq(value, element))
        .map(_.transformRecursively { case c: CharType => CharType(0, c.collation) })

    /** Pads `value IN (list)` whose value is a struct or array. */
    def padIn(i: In): Option[Expression] =
      pad(i.value +: i.list).map(padded => i.copy(value = padded.head, list = padded.tail))

    private def isNestedComparison(operands: Seq[Expression]): Boolean =
      isNestedType(operands.head.dataType) && !operands.forall(isColumn) && enabled

    private def pad(operands: Seq[Expression]): Option[Seq[Expression]] = {
      if (isNestedComparison(operands)) {
        CharVarcharUtils.nestedComparisonCharType(operands).flatMap {
          CharVarcharUtils.addPaddingInNestedComparison(operands, _, padCharCol)
        }
      } else {
        None
      }
    }

    /**
     * Returns the padded comparison. For the equality of an array column whose elements get
     * padded with an array of constants, the sizes are compared first, so that arrays of another
     * size are rejected without padding and copying every element.
     */
    private def withArraySizeCheck(
        comparison: BinaryComparison,
        paddedChildren: Seq[Expression]): Expression = {
      val padded = comparison.withNewChildren(paddedChildren)
      val columnAndSize = comparison match {
        case _: EqualTo | _: EqualNullSafe =>
          val Seq(left, right) = comparison.children
          Seq((left, paddedChildren.head, right), (right, paddedChildren.last, left)).collectFirst {
            case (column, _: ArrayTransform, other)
                if isColumn(column) && literalSize(other).nonEmpty =>
              column -> literalSize(other).get
          }
        case _ => None
      }
      columnAndSize match {
        case Some((column, size)) =>
          val sizeDiffers = Not(EqualTo(Size(column, legacySizeOfNull = false), Literal(size)))
          If(sizeDiffers, Literal(false), padded)
        case None => padded
      }
    }

    /**
     * The number of elements of a non-NULL array literal or an array of literals, also under a
     * cast that changes only nullability, which cannot fail.
     */
    private def literalSize(expression: Expression): Option[Int] = expression match {
      case Literal(array: ArrayData, _: ArrayType) => Some(array.numElements())
      case cast: Cast if CharVarcharUtils.isStructuralCast(cast) => literalSize(cast.child)
      case array: CreateArray if array.children.forall(_.isInstanceOf[Literal]) =>
        Some(array.children.length)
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

  /** The char type of a string column, parsed from its metadata. */
  private def charTypeOf(attr: Attribute): Option[CharType] =
    if (attr.dataType.isInstanceOf[StringType]) {
      CharVarcharUtils.getRawType(attr.metadata).collect { case c: CharType => c }
    } else {
      None
    }

  private def padAttrLitCmp(
      expr: Expression,
      c: CharType,
      padCharCol: Boolean,
      lit: Expression,
      constantString: ConstantString): Option[Seq[Expression]] = {
    constantString.unapply(lit).flatMap(literalCharLength).flatMap { stringLitLen =>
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
