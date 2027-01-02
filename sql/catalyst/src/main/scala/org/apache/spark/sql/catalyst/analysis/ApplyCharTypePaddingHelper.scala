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
  Cast,
  Expression,
  ExprId,
  ExprUtils,
  GreaterThan,
  Greatest,
  GroupedRowField,
  If,
  In,
  InSet,
  InSubquery,
  Length,
  ListQuery,
  Literal,
  NamedExpression,
  Or,
  OuterReference,
  ScalarSubquery,
  TryEval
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
import org.apache.spark.sql.catalyst.trees.TreePattern.{
  BINARY_COMPARISON,
  CURRENT_LIKE,
  IN,
  IN_SUBQUERY,
  INSET,
  PLAN_EXPRESSION
}
import org.apache.spark.sql.catalyst.util.{CharVarcharReadMode, CharVarcharUtils}
import org.apache.spark.sql.catalyst.util.CharVarcharUtils.createStringRPad
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{CharType, DataType, StringHelper, StringType, VarcharType}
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
   * A cast that type coercion adds to give a value with OBJECTs the common type of a comparison,
   * for example because the attribute names differ in case. The padding looks for a column below
   * it. When CHAR and VARCHAR are first-class types, the cast compares the CHAR types itself.
   */
  private object CommonTypeCast {
    def unapply(e: Expression): Option[Expression] = e match {
      case c: Cast if c.containsTag(Cast.OBJECT_COMPARISON) &&
          !SQLConf.get.charVarcharFirstClassTypes => Some(c.child)
      case _ => None
    }
  }

  /** A column or an outer reference to one, also below a [[CommonTypeCast]]. */
  private object ColumnOperand {
    def unapply(e: Expression): Option[Attribute] = e match {
      case AttrOrOuterRef(attr) => Some(attr)
      case CommonTypeCast(AttrOrOuterRef(attr)) => Some(attr)
      case _ => None
    }
  }

  /** An element of an IN list that is a column, also below a [[CommonTypeCast]]. */
  private object ColumnElement {
    def unapply(e: Expression): Option[Attribute] = e match {
      case a: Attribute => Some(a)
      case CommonTypeCast(a: Attribute) => Some(a)
      case _ => None
    }
  }

  /** Replaces the column `attr` that `operand` matched as a [[ColumnOperand]] with `padded`. */
  private def replaceColumn(operand: Expression, attr: Attribute, padded: Expression): Expression =
    operand match {
      case _ if padded eq attr => operand
      case CommonTypeCast(child) =>
        operand.withNewChildren(Seq(replaceColumn(child, attr, padded)))
      case _: OuterReference =>
        padded.transform { case a: Attribute if a.semanticEquals(attr) => OuterReference(a) }
      case _ => padded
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
   * A session constant (see `isSessionConstant`), such as `current_catalog()`, is constant too,
   * but its value is only known when the query runs, so `unapply` does not return it.
   *
   * TODO: Other subqueries, e.g. a UNION ALL of constants, a constant over a relation or an
   * aggregate, and expressions over a constant subquery, e.g. `upper((SELECT 'a'))`, are not
   * recognized and stay unpadded.
   */
  private[sql] class ConstantString(plan: LogicalPlan) {
    private lazy val cteDefs: Map[Long, LogicalPlan] =
      plan.collectWithSubqueries { case d: CTERelationDef => d.id -> d.child }.toMap

    /**
     * Whether `e` has a shape that `isConstant` may accept: a form that `unapply` may recognize, or
     * an expression that reads a session value (see `isSessionConstant`). It is checked before the
     * char type of the column compared with `e` is parsed, so it must admit every form that
     * `isConstant` accepts.
     */
    def isCandidate(e: Expression): Boolean =
      e.foldable || e.isInstanceOf[ScalarSubquery] || e.containsPattern(CURRENT_LIKE)

    /** Whether `e` is a constant that `unapply` recognizes, or a session constant. */
    def isConstant(e: Expression): Boolean = unapply(e).isDefined || isSessionConstant(e)

    /**
     * Whether `e` is a string that reads a session value, such as the current catalog, schema,
     * path, user or time zone, and is constant otherwise, e.g. `current_catalog()` or
     * `upper(current_user())`. The optimizer replaces these reads with literals (see
     * `ReplaceCurrentLike` and `ComputeCurrentTime`) only after the padding is decided, so the
     * length of `e` is not known here: a comparison with it is padded to a length computed when
     * the query runs (see `padToRuntimeLength`). A subquery is not one, even if its plan reads a
     * session value.
     */
    def isSessionConstant(e: Expression): Boolean =
      !e.foldable && e.deterministic && e.dataType.isInstanceOf[StringType] &&
        e.containsPattern(CURRENT_LIKE) && !e.containsPattern(PLAN_EXPRESSION) &&
        withSessionValuesInlined(e).foldable

    /** Whether a session constant may fail to evaluate, such as `element_at` in ANSI mode. */
    def mayFail(sessionConstant: Expression): Boolean =
      !ExprUtils.canEvaluateUnconditionally(withSessionValuesInlined(sessionConstant))

    /**
     * Whether `e` can be evaluated on any row without failing, as
     * `ExprUtils.canEvaluateUnconditionally` decides, where a session constant counts as the
     * literal that the optimizer replaces its session values with.
     */
    def canEvaluateUnconditionally(e: Expression): Boolean =
      ExprUtils.canEvaluateUnconditionally(e) || (isSessionConstant(e) && !mayFail(e))

    // `e` with each session value it reads replaced with a literal, as the optimizer replaces it.
    // Only whether the result is foldable or can fail is checked, so the literal is NULL.
    private def withSessionValuesInlined(e: Expression): Expression =
      e.transformUpWithPruning(_.containsPattern(CURRENT_LIKE)) {
        case sessionValue if sessionValue.children.isEmpty =>
          Literal.create(null, sessionValue.dataType)
      }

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
    val inWithMixedPadding = new InWithMixedPadding(constantString)
    expression match {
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
          if Seq(left, right).exists {
            case GroupedRowFieldOperand(_) | CommonTypeCast(GroupedRowFieldOperand(_)) => true
            case _ => false
          } =>
        val operands = Seq(left, right).map {
          case GroupedRowFieldOperand(operand) => operand
          case cast @ CommonTypeCast(GroupedRowFieldOperand(operand)) =>
            cast.withNewChildren(Seq(operand))
          case other => other
        }
        val unpadded = b.withNewChildren(operands)
        singleNodePaddingForStringComparison(unpadded, padCharCol, constantString) match {
          case padded: BinaryComparison if !padded.fastEquals(unpadded) =>
            padded.withNewChildren(padded.children.zip(Seq(left, right)).map {
              case (child, field @ GroupedRowFieldOperand(operand)) =>
                child.transformUp { case e if e.semanticEquals(operand) => field }
              case (child, CommonTypeCast(field @ GroupedRowFieldOperand(operand))) =>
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
            case PaddedLiteral => padInWithLiterals(in, padCharCol, constantString, valueCharType)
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
        padInWithLiterals(i, padCharCol, constantString)

      // A list of string literals, subqueries that return constant strings and session constants.
      case i @ In(AttrOrOuterRef(attr), list)
          if i.resolved && attr.dataType.isInstanceOf[StringType] &&
            list.forall(constantString.isCandidate) =>
        charTypeOf(attr)
          .filter(_ => list.forall(constantString.isConstant))
          .map(c => padInWithLiterals(i, padCharCol, constantString, Some(c)))
          .getOrElse(i)

      // Such as the guard that PIVOT builds over its listed values.
      case i @ InSet(AttrOrOuterRef(attr), _)
          if i.resolved && attr.dataType.isInstanceOf[StringType] =>
        padInSetWithLiterals(i, padCharCol)

      // For char type column or inner field comparison, pad the shorter one to the longer length.
      case b @ BinaryComparison(e1 @ ColumnOperand(left), e2 @ ColumnOperand(right))
          // For the same attribute, they must be the same length and no padding is needed.
          if !left.semanticEquals(right) =>
        val Seq(newLeft, newRight) =
          CharVarcharUtils.addPaddingInStringComparison(Seq(left, right), padCharCol)
        b.withNewChildren(
          Seq(replaceColumn(e1, left, newLeft), replaceColumn(e2, right, newRight)))

      case i @ In(ColumnOperand(_), list) if list.forall(ColumnElement.unapply(_).isDefined) =>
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
   * Pads `value IN (list)` whose value is a CHAR column and whose elements are all foldable,
   * subqueries that return a constant string, or session constants, as the comparisons of the
   * value with string literals pad it.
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
          case c: CharType if i.list.exists(constantString.isSessionConstant) =>
            val (paddedValue, paddedList) =
              padToRuntimeLength(e, c.length, padCharCol, i.list, constantString)
            Some(i.copy(value = paddedValue, list = paddedList))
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
    case e @ ColumnOperand(attr) =>
      val columns = i.list.collect { case ColumnElement(column) => column }
      val newChildren =
        CharVarcharUtils.addPaddingInStringComparison(attr +: columns, padCharCol)
      i.copy(
        value = replaceColumn(e, attr, newChildren.head),
        list = i.list.zip(columns).zip(newChildren.tail).map { case ((element, column), padded) =>
          replaceColumn(element, column, padded)
        })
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
   * every column. If type coercion casts it to the common type of values with OBJECTs, and CHAR
   * and VARCHAR are not first-class types, it is padded below the cast. The other values and
   * columns are left as they are, such as a STRUCT column without OBJECTs that coercion casts.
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
    // The casts that type coercion adds to the columns of the subquery.
    val castOutputs = query.plan match {
      case Project(projectList, _) =>
        projectList.collect { case a @ Alias(CommonTypeCast(_), _) => a.exprId -> a.child }.toMap
      case _ => Map.empty[ExprId, Expression]
    }
    val paddedCasts = mutable.Map.empty[ExprId, Expression]
    val paddedPairs = i.values.zip(outputs).map {
      case (e @ ColumnOperand(attr), output) if !attr.semanticEquals(output) =>
        castOutputs.get(output.exprId) match {
          case Some(cast @ ColumnOperand(column)) =>
            val Seq(newValue, newColumn) =
              CharVarcharUtils.addPaddingInStringComparison(Seq(attr, column), padCharCol)
            if (newColumn ne column) {
              paddedCasts(output.exprId) = replaceColumn(cast, column, newColumn)
            }
            replaceColumn(e, attr, newValue) -> output
          case _ =>
            val Seq(newValue, newOutput) =
              CharVarcharUtils.addPaddingInStringComparison(Seq(attr, output), padCharCol)
            replaceColumn(e, attr, newValue) -> newOutput
        }
      case (value, output) => value -> output
    }
    val (newValues, newOutputs) = paddedPairs.unzip
    val outputsPadded = newOutputs.zip(outputs).exists { case (n, o) => n ne o }
    if (!outputsPadded && paddedCasts.isEmpty &&
        newValues.zip(i.values).forall { case (n, v) => n eq v }) {
      i
    } else {
      val planWithPaddedCasts = query.plan match {
        case p: Project if paddedCasts.nonEmpty =>
          p.copy(projectList = p.projectList.map {
            case a: Alias if paddedCasts.contains(a.exprId) =>
              a.withNewChildren(Seq(paddedCasts(a.exprId))).asInstanceOf[NamedExpression]
            case other => other
          })
        case other => other
      }
      val newPlan = if (outputsPadded) {
        val projectList = newOutputs.zip(outputs).map {
          case (output: Attribute, _) => output
          case (padded, output) => Alias(padded, output.name)()
        } ++ query.plan.output.drop(outputs.length)
        Project(projectList, planWithPaddedCasts)
      } else {
        planWithPaddedCasts
      }
      val newQuery = if (newPlan eq query.plan) query else query.withNewPlan(newPlan)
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

  private def inElementPadding(
      valueIsChar: Boolean,
      element: Expression,
      constantString: ConstantString): InElementPadding =
    element match {
      case e if e.foldable => if (valueIsChar) PaddedLiteral else NotPadded
      case e
          if valueIsChar && constantString.isCandidate(e) && constantString.isConstant(e) =>
        PaddedLiteral
      case ColumnElement(a) =>
        CharVarcharUtils.getRawType(a.dataType, a.metadata)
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
   * char type of the value if it has one.
   *
   * The INs are combined with OR, which evaluates them in order, and each IN evaluates its
   * elements in order until one matches. If every element can be evaluated on any row, the
   * elements are grouped by how they are padded, so that e.g. all the string literals stay in one
   * IN. Otherwise grouping could evaluate an element that can fail, or is non-deterministic,
   * before an element written ahead of it that matches, so the list is split into its runs of
   * consecutive elements that are padded the same way, in the order written.
   */
  private class InWithMixedPadding(constantString: ConstantString) {
    private type Groups = Seq[(InElementPadding, Seq[Expression])]

    def unapply(in: In): Option[(Option[CharType], Groups)] = in.value match {
      // A list of only constants is padded the same way, so do not parse any raw type for it.
      case ColumnOperand(attr) if in.resolved && !in.list.forall(_.foldable) =>
        // Parse the raw type of the value once, not once per element.
        CharVarcharUtils.getRawType(attr.dataType, attr.metadata).flatMap { valueRawType =>
          val valueCharType = Some(valueRawType).collect { case c: CharType => c }
          val valueIsChar = valueCharType.isDefined
          val paddings = in.list.map(inElementPadding(valueIsChar, _, constantString))
          val distinctPaddings = paddings.distinct
          if (distinctPaddings.length <= 1) {
            None
          } else if (in.list.forall(constantString.canEvaluateUnconditionally)) {
            Some(valueCharType -> distinctPaddings.map { padding =>
              padding -> in.list.zip(paddings).collect { case (e, p) if p == padding => e }
            })
          } else {
            val runs = in.list.zip(paddings)
              .foldRight(List.empty[(InElementPadding, List[Expression])]) {
                case ((element, padding), (p, run) :: rest) if p == padding =>
                  (p, element :: run) :: rest
                case ((element, padding), rest) => (padding, element :: Nil) :: rest
              }
            Some(valueCharType -> runs)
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
    if (constantString.isSessionConstant(lit)) {
      val (paddedExpr, paddedLit) =
        padToRuntimeLength(expr, c.length, padCharCol, Seq(lit), constantString)
      Some(paddedExpr +: paddedLit)
    } else constantString.unapply(lit).flatMap(literalCharLength).flatMap { stringLitLen =>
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

  /**
   * Pads a CHAR column `expr` of length `charLength`, and the constants it is compared with, some
   * of which are session constants, as a comparison with string literals pads them: both sides
   * to the longest of `charLength` and the lengths of the constants, and the column to its own
   * length if `padCharCol`. The length is computed when the query runs, from the session
   * constants and the lengths of the other constants. A NULL constant, or one that fails to
   * evaluate, does not count. Such a constant is left as it is, but a session constant is padded,
   * and a failing one still fails only where the comparison evaluates it: the length is computed
   * for every row, so the length of a session constant that may fail is NULL if it fails. Once the
   * optimizer replaces the session values with literals, the length and the padded constants fold
   * to what a comparison with those literals is padded with.
   */
  private def padToRuntimeLength(
      expr: Expression,
      charLength: Int,
      padCharCol: Boolean,
      constants: Seq[Expression],
      constantString: ConstantString): (Expression, Seq[Expression]) = {
    val sessionConstants = constants.map(constantString.isSessionConstant)
    val knownLengths = constants.zip(sessionConstants).map {
      case (_, true) => None
      case (constant, false) => constantString.charLength(constant)
    }
    val targetLen = Greatest(Literal((charLength +: knownLengths.flatten).max) +:
      constants.zip(sessionConstants).collect {
        case (constant, true) if constantString.mayFail(constant) => TryEval(Length(constant))
        case (constant, true) => Length(constant)
      })
    val paddedExpr = if (padCharCol) {
      createStringRPad(expr, targetLen)
    } else {
      If(GreaterThan(targetLen, Literal(charLength)), createStringRPad(expr, targetLen), expr)
    }
    val paddedConstants = constants.zip(sessionConstants.zip(knownLengths)).map {
      case (constant, (isSessionConstant, knownLength)) =>
        if (isSessionConstant || knownLength.isDefined) {
          createStringRPad(constant, targetLen)
        } else {
          constant
        }
    }
    (paddedExpr, paddedConstants)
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
