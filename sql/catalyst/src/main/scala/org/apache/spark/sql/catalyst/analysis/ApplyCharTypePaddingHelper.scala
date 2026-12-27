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
  ExprUtils,
  GetStructField,
  GroupedRowField,
  In,
  InSet,
  InSubquery,
  ListQuery,
  Literal,
  NamedExpression,
  Or,
  OuterReference,
  ScalarSubquery,
  SubExprUtils
}
import org.apache.spark.sql.catalyst.parser.ParseException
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
  IN,
  IN_SUBQUERY,
  INSET,
  OUTER_REFERENCE
}
import org.apache.spark.sql.catalyst.trees.TreePatternBits
import org.apache.spark.sql.catalyst.util.{CharVarcharReadMode, CharVarcharUtils}
import org.apache.spark.sql.catalyst.util.CharVarcharUtils.createStringRPad
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{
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
   * A column, or a field of a struct column reached through [[GetStructField]], with the raw type
   * of that column or field. The raw type is the one recorded in the column's metadata, so a CHAR
   * or VARCHAR field keeps its length although its data type is a string.
   */
  object RawTypedRef {
    // Only a string value has a CHAR raw type: one of another type, e.g. after a cast, has none.
    // It can be a string of any collation, as Dataset.to can change the collation of a column
    // while it keeps its metadata.
    def unapply(e: Expression): Option[CharType] = rawType(e).collect {
      case c: CharType if e.dataType.isInstanceOf[StringType] => c
    }

    private def rawType(e: Expression): Option[DataType] = e match {
      case AttrOrOuterRef(attr) =>
        try {
          CharVarcharUtils.getRawType(attr.metadata)
        } catch {
          // TODO: the raw type string is a catalogString, which writes the names of struct fields
          // unquoted, so a name such as `a-b` doesn't parse back, and the CHAR fields of such a
          // column are not padded in comparisons.
          case _: ParseException => None
        }
      case GetStructField(child, ordinal, _) =>
        child.dataType match {
          case current: StructType =>
            // The raw struct usually has the fields of the current one. Dataset.to can reorder
            // and rename the fields of a struct at any level, and keeps the column's metadata,
            // so a field with another name is looked up by name, as Dataset.to matches them.
            val name = current(ordinal).name
            rawType(child).flatMap {
              case raw: StructType =>
                raw.lift(ordinal).filter(_.name == name)
                  .orElse(raw.fields.find(f => SQLConf.get.resolver(f.name, name)))
              case _ => None
            }.map(_.dataType)
          case _ => None
        }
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
   * Pads the string comparisons with CHAR columns that contain an outer reference in the
   * operators of a resolved subquery plan, as the configs decide, see
   * [[stringComparisonPadCharCol]]. It does not descend into the plans of the subqueries nested
   * in it, which are padded when they are resolved, and it leaves the comparisons without an
   * outer reference to the [[ApplyCharTypePadding]] rule, which runs after resolution.
   *
   * It calls `onSameTypedColumnsPadded` before it pads two columns of the same type if the padding
   * of a side that is an outer reference refers to its column more than once, see
   * [[singleNodePaddingForStringComparison]].
   */
  private[sql] def paddingForCorrelatedStringComparison(
      plan: LogicalPlan,
      conf: SQLConf,
      onSameTypedColumnsPadded: () => Unit): LogicalPlan = {
    stringComparisonPadCharCol(conf) match {
      case Some(padCharCol) =>
        val constantString = new ConstantString(plan)
        val cond = (bits: TreePatternBits) => bits.containsPattern(OUTER_REFERENCE) &&
          bits.containsAnyPattern(BINARY_COMPARISON, IN, IN_SUBQUERY)
        plan.resolveOperatorsUpWithPruning(cond) {
          case operator =>
            operator.transformExpressionsUpWithPruning(cond) {
              case e if !e.childrenResolved => e
              // The tree pattern bits of a subquery expression include those of its plan, so an
              // IN subquery whose list query alone refers to this plan passes `cond`. Pad only the
              // comparisons whose own operands hold an outer reference.
              case e @ (_: BinaryComparison | _: In | _: InSubquery)
                  if !SubExprUtils.containsOuter(e) => e
              case withChildrenResolved =>
                singleNodePaddingForStringComparison(
                  withChildrenResolved,
                  padCharCol,
                  constantString,
                  Some(onSameTypedColumnsPadded)
                )
            }
        }
      case None => plan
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
   * needs no padding. If `onSameTypedColumnsPadded` is given, it is called before such columns are
   * padded if the padding of a side that is an outer reference refers to its column more than
   * once, as the padding of a nullable struct column does. The value and the columns of
   * `value IN (list)` are padded without calling it, whatever their types and expression IDs.
   */
  private[sql] def singleNodePaddingForStringComparison(
      expression: Expression,
      padCharCol: Boolean,
      constantString: ConstantString,
      onSameTypedColumnsPadded: Option[() => Unit] = None): Expression = {
    val inWithMixedPadding = new InWithMixedPadding(constantString)
    expression match {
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

      // String literal is treated as char type when it's compared to a char type column.
      // We should pad the shorter one to the longer length.
      // The char type of the column is checked before the constant is extracted, so that a
      // subquery compared with a column of another type is not walked. With a constant on one
      // side, none of the cases below can match.
      case b @ BinaryComparison(e, lit) if isStringConstantCandidate(lit, constantString) =>
        e match {
          case RawTypedRef(c) =>
            padAttrLitCmp(e, c, padCharCol, lit, constantString)
              .map(b.withNewChildren)
              .getOrElse(b)
          case _ => b
        }

      case b @ BinaryComparison(lit, e) if isStringConstantCandidate(lit, constantString) =>
        e match {
          case RawTypedRef(c) =>
            padAttrLitCmp(e, c, padCharCol, lit, constantString)
              .map(newChildren => b.withNewChildren(newChildren.reverse))
              .getOrElse(b)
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

      // As above, the raw type is only parsed once the list is known to be constants.
      case i @ In(e, list)
          if e.dataType.isInstanceOf[StringType] && i.resolved && list.forall(_.foldable) =>
        padInWithLiterals(i, padCharCol, constantString)

      // A list of string literals and subqueries that return constant strings.
      case i @ In(e, list)
          if e.dataType.isInstanceOf[StringType] && i.resolved &&
            list.forall(constantString.isCandidate) =>
        RawTypedRef.unapply(e)
          .filter(_ => list.forall(constantString.unapply(_).isDefined))
          .map(c => padInWithLiterals(i, padCharCol, constantString, Some(c)))
          .getOrElse(i)

      // Such as the guard that PIVOT builds over its listed values.
      case i @ InSet(AttrOrOuterRef(attr), _)
          if i.resolved && attr.dataType.isInstanceOf[StringType] =>
        padInSetWithLiterals(i, padCharCol)

      // For char type column or inner field comparison, pad the shorter one to the longer length.
      // TODO: a CHAR field of a struct compared with another field or with a column, such as
      // s.c = s2.c or s.c = c, is not padded yet, nor are CHAR array elements or map values.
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
        onSameTypedColumnsPadded.foreach { callback =>
          checkSameTypedColumnsPadded(
            Seq(e1 -> newChildren.head, e2 -> newChildren(1)), left, right, callback)
        }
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
          .getOrElse(
            padInSubqueryWithColumns(i, query, padCharCol, onSameTypedColumnsPadded))

      case other => other
    }
  }

  /**
   * Pads `value IN (list)` whose value is a CHAR column, or a CHAR field of a struct column, and
   * whose elements are all foldable, or subqueries that return a constant string, as the
   * comparisons of the value with string literals pad it. `parsedCharType` is the raw type of the
   * value if it was already parsed.
   */
  private def padInWithLiterals(
      i: In,
      padCharCol: Boolean,
      constantString: ConstantString,
      parsedCharType: Option[CharType] = None): Expression =
    parsedCharType.orElse(RawTypedRef.unapply(i.value)) match {
      case Some(c) =>
        // Compute the length of every list element in place, so that each length stays aligned
        // with the element it came from. NULL elements, and elements that fail to evaluate, have
        // no length: they can never match, so they are left untouched instead of being padded.
        val literalCharLengths = i.list.map(constantString.charLength)
        val targetLen = (c.length +: literalCharLengths.flatten).max
        i.copy(
          value = addPadding(i.value, c.length, targetLen, alwaysPad = padCharCol),
          list = i.list.zip(literalCharLengths).map {
            case (lit, Some(charLength)) =>
              addPadding(lit, charLength, targetLen, alwaysPad = false)
            case (lit, None) => lit
          }
        )
      case None => i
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
   * type column or a char type field of a struct column, or the subquery does not return a
   * non-NULL constant string.
   */
  private def padInSubqueryWithConstant(
      i: InSubquery,
      query: ListQuery,
      padCharCol: Boolean,
      constantString: ConstantString): Option[Expression] = i.values match {
    case Seq(e)
        if e.dataType.isInstanceOf[StringType] && !query.isCorrelated &&
          query.joinCond.isEmpty && query.plan.output.length == 1 =>
      RawTypedRef.unapply(e)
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
      padCharCol: Boolean,
      onSameTypedColumnsPadded: Option[() => Unit]): Expression = {
    val outputs = query.childOutputs
    val paddedPairs = i.values.zip(outputs).map {
      case (e @ AttrOrOuterRef(attr), output) if !attr.semanticEquals(output) =>
        val Seq(newValue, newOutput) =
          CharVarcharUtils.addPaddingInStringComparison(Seq(attr, output), padCharCol)
        onSameTypedColumnsPadded.foreach { callback =>
          checkSameTypedColumnsPadded(Seq(e -> newValue), attr, output, callback)
        }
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

  /**
   * Calls `onSameTypedColumnsPadded` if `left` and `right` have the same type and the padding of a
   * side that is an outer reference refers to its column more than once. `sides` holds the sides
   * of the comparison of `left` and `right` that can be outer references, each with its padding.
   * A padding that refers to the outer column once, such as that of a CHAR or an array column,
   * leaves the outer references of the subquery as they are, see
   * [[SubqueryExpressionResolver.padStringComparisons]].
   */
  private def checkSameTypedColumnsPadded(
      sides: Seq[(Expression, Expression)],
      left: Attribute,
      right: Attribute,
      onSameTypedColumnsPadded: () => Unit): Unit = {
    val outerColumnReferredMoreThanOnce = sides.exists {
      case (OuterReference(outer: Attribute), padded) =>
        padded.collect { case a: Attribute if a.semanticEquals(outer) => a }.length > 1
      case _ => false
    }
    if (outerColumnReferredMoreThanOnce &&
        CharVarcharUtils.getRawType(left.dataType, left.metadata) ==
          CharVarcharUtils.getRawType(right.dataType, right.metadata)) {
      onSameTypedColumnsPadded()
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
      case AttrOrOuterRef(attr) if in.resolved && !in.list.forall(_.foldable) =>
        // Parse the raw type of the value once, not once per element.
        CharVarcharUtils.getRawType(attr.metadata).flatMap { valueRawType =>
          val valueCharType = Some(valueRawType).collect { case c: CharType => c }
          val valueIsChar = valueCharType.isDefined
          val paddings = in.list.map(inElementPadding(valueIsChar, _, constantString))
          val distinctPaddings = paddings.distinct
          if (distinctPaddings.length <= 1) {
            None
          } else if (in.list.forall(ExprUtils.canEvaluateUnconditionally)) {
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

  private def isStringConstantCandidate(e: Expression, constantString: ConstantString): Boolean =
    e.dataType.isInstanceOf[StringType] && constantString.isCandidate(e)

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
