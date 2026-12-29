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

import org.apache.spark.sql.catalyst.expressions.{Alias, ArrayRepeat, ArrayTransform, Ascending,
  AttributeReference, Cast, CreateArray, CreateNamedStruct, EqualNullSafe, EqualTo, EvalMode,
  Expression, If, In, InSubquery, LessThan, ListQuery, Literal, Not, Or, ScalarSubquery, Size,
  SortOrder}
import org.apache.spark.sql.catalyst.plans.PlanTest
import org.apache.spark.sql.catalyst.plans.logical.{CTERelationDef, CTERelationRef, Distinct,
  Filter, Limit, LocalRelation, LogicalPlan, OneRowRelation, Project, Sort, SubqueryAlias,
  WithCTE}
import org.apache.spark.sql.catalyst.util.{ArrayData, CharVarcharUtils}
import org.apache.spark.sql.catalyst.util.CharVarcharUtils.{
  createStringRPad,
  CHAR_VARCHAR_TYPE_STRING_METADATA_KEY
}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{ArrayType, CharType, IntegerType, MetadataBuilder, StringType,
  VarcharType}

class ApplyCharTypePaddingHelperSuite extends PlanTest {

  private val c = AttributeReference("c", StringType,
    metadata = new MetadataBuilder()
      .putString(CHAR_VARCHAR_TYPE_STRING_METADATA_KEY, "char(5)").build())()
  private val s = AttributeReference("s", StringType)()
  private val relation = LocalRelation(c, s)

  private def pad(plan: LogicalPlan, padCharCol: Boolean = false): LogicalPlan =
    ApplyCharTypePaddingHelper.paddingForStringComparison(plan, padCharCol)

  private def where(condition: Expression): LogicalPlan = Filter(condition, relation)

  private def rpad(e: Expression, len: Int): Expression = createStringRPad(e, Literal(len))

  private def constantQuery(value: String): LogicalPlan =
    Project(Seq(Alias(Literal(value), "v")()), OneRowRelation())

  private val nullQuery: LogicalPlan =
    Project(Seq(Alias(Literal(null, StringType), "v")()), OneRowRelation())

  private def assertUnchanged(plan: LogicalPlan): Unit = assert(pad(plan) === plan)

  test("scalar subquery that returns a constant string is padded like the literal") {
    val sub = ScalarSubquery(constantQuery("US"))
    assert(pad(where(EqualTo(c, sub))) === where(EqualTo(c, rpad(sub, 5))))
    assert(pad(where(EqualTo(sub, c))) === where(EqualTo(rpad(sub, 5), c)))
    assert(pad(where(LessThan(c, sub))) === where(LessThan(c, rpad(sub, 5))))
    assert(pad(where(EqualTo(c, Literal("US")))) === where(EqualTo(c, rpad(Literal("US"), 5))))
    // The char type column is padded too when the predicate pads it.
    assert(pad(where(EqualTo(c, sub)), padCharCol = true) ===
      where(EqualTo(rpad(c, 5), rpad(sub, 5))))
    // A longer constant pads the column instead.
    val longSub = ScalarSubquery(constantQuery("US    "))
    assert(pad(where(EqualTo(c, longSub))) === where(EqualTo(rpad(c, 6), longSub)))
  }

  test("constant read through one-row projections, subquery aliases and CTEs") {
    // SELECT 'US' FROM (SELECT 1) s
    val wrapped = ScalarSubquery(Project(Seq(Alias(Literal("US"), "v")()),
      SubqueryAlias("s", Project(Seq(Alias(Literal(1), "one")()), OneRowRelation()))))
    assert(pad(where(EqualTo(c, wrapped))) === where(EqualTo(c, rpad(wrapped, 5))))

    // SELECT v FROM (SELECT 'US' AS v, 1 AS x) s
    val v = Alias(Literal("US"), "v")()
    val inner = SubqueryAlias("s",
      Project(Seq(v, Alias(Literal(1), "x")()), OneRowRelation()))
    val throughColumn = ScalarSubquery(Project(Seq(v.toAttribute), inner))
    assert(pad(where(EqualTo(c, throughColumn))) === where(EqualTo(c, rpad(throughColumn, 5))))

    // SELECT v AS w FROM (SELECT 'US' AS v, 1 AS x) s
    val renamed = ScalarSubquery(Project(Seq(Alias(v.toAttribute, "w")()), inner))
    assert(pad(where(EqualTo(c, renamed))) === where(EqualTo(c, rpad(renamed, 5))))

    // A cast to plain STRING, as a view adds, keeps the constant.
    val castToString =
      ScalarSubquery(Project(Seq(Alias(Cast(v.toAttribute, StringType), "w")()), inner))
    assert(pad(where(EqualTo(c, castToString))) === where(EqualTo(c, rpad(castToString, 5))))

    // WITH k AS (SELECT 'US' AS v) ... (SELECT v FROM k)
    val cteDef = CTERelationDef(constantQuery("US"))
    val refOutput = AttributeReference("v", StringType)()
    val ref = CTERelationRef(cteDef.id, _resolved = true, Seq(refOutput), isStreaming = false)
    val fromCte = ScalarSubquery(Project(Seq(refOutput), ref))
    assert(pad(WithCTE(where(EqualTo(c, fromCte)), Seq(cteDef))) ===
      WithCTE(where(EqualTo(c, rpad(fromCte, 5))), Seq(cteDef)))

    // WITH p AS (SELECT 1 AS n, 'US' AS cc) ... (SELECT cc FROM p): the reference's column is
    // mapped to the definition's by position.
    val twoColumnDef = CTERelationDef(
      Project(Seq(Alias(Literal(1), "n")(), Alias(Literal("US"), "cc")()), OneRowRelation()))
    val refN = AttributeReference("n", IntegerType)()
    val refCc = AttributeReference("cc", StringType)()
    val twoColumnRef =
      CTERelationRef(twoColumnDef.id, _resolved = true, Seq(refN, refCc), isStreaming = false)
    val fromSecondColumn = ScalarSubquery(Project(Seq(refCc), twoColumnRef))
    assert(pad(WithCTE(where(EqualTo(c, fromSecondColumn)), Seq(twoColumnDef))) ===
      WithCTE(where(EqualTo(c, rpad(fromSecondColumn, 5))), Seq(twoColumnDef)))
  }

  test("constant read through operators that return a subset of their child's rows") {
    val query = constantQuery("US")
    val v = query.output.head
    Seq(
      Limit(Literal(1), query),
      Sort(Seq(SortOrder(v, Ascending)), true, query),
      Filter(Literal(true), query),
      Distinct(query),
      Project(Seq(v), Filter(Literal(true), SubqueryAlias("s", query)))
    ).foreach { plan =>
      val sub = ScalarSubquery(plan)
      assert(pad(where(EqualTo(c, sub))) === where(EqualTo(c, rpad(sub, 5))), plan)
    }
  }

  test("IN list that mixes literals with constant subqueries pads all elements") {
    val sub = ScalarSubquery(constantQuery("US"))
    assert(pad(where(In(c, Seq(Literal("DE"), sub)))) ===
      where(In(c, Seq(rpad(Literal("DE"), 5), rpad(sub, 5)))))
    // A NULL element is left as it is, and the other elements are still padded.
    val nullSub = ScalarSubquery(nullQuery)
    assert(pad(where(In(c, Seq(Literal("US"), nullSub)))) ===
      where(In(c, Seq(rpad(Literal("US"), 5), nullSub))))
    assert(pad(where(In(c, Seq(Literal("US"), sub))), padCharCol = true) ===
      where(In(rpad(c, 5), Seq(rpad(Literal("US"), 5), rpad(sub, 5)))))
    // A list that also has a STRING column pads the constant subquery with the literals only.
    assert(pad(where(In(c, Seq(s, sub)))) ===
      where(Or(In(c, Seq(s)), In(c, Seq(rpad(sub, 5))))))
    // A subquery is not evaluated unconditionally, so the list is split in the written order.
    val deSub = ScalarSubquery(constantQuery("DE"))
    assert(pad(where(In(c, Seq(sub, s, deSub)))) ===
      where(Or(Or(In(c, Seq(rpad(sub, 5))), In(c, Seq(s))), In(c, Seq(rpad(deSub, 5))))))
    // A value that is not a string is left unchanged.
    val i = AttributeReference("i", IntegerType)()
    val ints = Filter(In(i, Seq(Literal(1), Literal(2))), LocalRelation(i))
    assert(pad(ints) === ints)
  }

  test("IN subquery that returns a constant string pads its output") {
    val query = constantQuery("US")
    val in = InSubquery(Seq(c), ListQuery(query, numCols = 1))
    pad(where(in)) match {
      case Filter(InSubquery(Seq(value), ListQuery(Project(Seq(Alias(padded, "v")), child),
          _, _, _, _, _)), `relation`) =>
        assert(value === c)
        assert(child === query)
        assert(padded === rpad(query.output.head, 5))
      case other => fail(s"Unexpected plan:\n$other")
    }

    // The value is padded too when the predicate pads it.
    pad(where(in), padCharCol = true) match {
      case Filter(InSubquery(Seq(value), ListQuery(Project(Seq(Alias(padded, "v")), child),
          _, _, _, _, _)), `relation`) =>
        assert(value === rpad(c, 5))
        assert(child === query)
        assert(padded === rpad(query.output.head, 5))
      case other => fail(s"Unexpected plan:\n$other")
    }

    // A longer constant pads the value, and leaves the subquery as it is.
    val longIn = InSubquery(Seq(c), ListQuery(constantQuery("US    "), numCols = 1))
    assert(pad(where(longIn)) === where(longIn.copy(values = Seq(rpad(c, 6)))))
  }

  test("subqueries that do not return a constant string are not padded") {
    // A subquery that returns a column is compared like the column.
    val column = Project(Seq(s), relation)
    assertUnchanged(where(EqualTo(c, ScalarSubquery(column))))
    // Only the literal is padded, as in `c = 'DE' OR c = (SELECT s ...)`.
    val columnSub = ScalarSubquery(column)
    assert(pad(where(In(c, Seq(Literal("DE"), columnSub)))) ===
      where(Or(In(c, Seq(rpad(Literal("DE"), 5))), In(c, Seq(columnSub)))))
    assertUnchanged(where(InSubquery(Seq(c), ListQuery(column, numCols = 1))))
    assertUnchanged(where(EqualTo(c, s)))
    // A constant over a relation that may return any number of rows.
    assertUnchanged(where(EqualTo(c,
      ScalarSubquery(Project(Seq(Alias(Literal("US"), "v")()), relation)))))
    // A correlated subquery.
    assertUnchanged(where(EqualTo(c, ScalarSubquery(constantQuery("US"), outerAttrs = Seq(s)))))
    // A cast to CHAR or VARCHAR can change the value, so the constant is not followed.
    val longInner = SubqueryAlias("s",
      Project(Seq(Alias(Literal("USAXXY"), "v")()), OneRowRelation()))
    Seq(CharType(5), VarcharType(3)).foreach { dt =>
      val sub = ScalarSubquery(Project(
        Seq(Alias(Cast(longInner.output.head, dt), "w")()), longInner))
      assertUnchanged(where(EqualTo(c, sub)))
    }
    // A list whose only element is a subquery that returns a column is left unchanged, even when
    // the predicate pads the char type column.
    val onlyColumnSub = where(In(c, Seq(ScalarSubquery(column))))
    assert(pad(onlyColumnSub, padCharCol = true) === onlyColumnSub)
    // A NULL constant never matches.
    assertUnchanged(where(EqualTo(c, ScalarSubquery(nullQuery))))
    assertUnchanged(where(InSubquery(Seq(c), ListQuery(nullQuery, numCols = 1))))
    // A constant that fails to evaluate is left to fail when the query runs.
    val failing = Project(Seq(Alias(Cast(Cast(Literal("x"), IntegerType, evalMode = EvalMode.ANSI),
      StringType), "v")()), OneRowRelation())
    assertUnchanged(where(EqualTo(c, ScalarSubquery(failing))))
    // The subquery is left unpadded, and the literal is padded as in `c = 'US'`.
    val failingSub = ScalarSubquery(failing)
    assert(pad(where(In(c, Seq(Literal("US"), failingSub)))) ===
      where(Or(In(c, Seq(rpad(Literal("US"), 5))), In(c, Seq(failingSub)))))
    assertUnchanged(where(InSubquery(Seq(c), ListQuery(failing, numCols = 1))))
    // A string column that is not a char type column.
    assertUnchanged(where(EqualTo(s, ScalarSubquery(constantQuery("US")))))
  }

  test("row values and arrays with CHAR fields are padded field by field") {
    val i = AttributeReference("i", IntegerType)()
    val v = AttributeReference("v", StringType)()
    def row(fields: Expression*): CreateNamedStruct = CreateNamedStruct(
      fields.zipWithIndex.flatMap { case (f, n) => Seq(Literal(s"col${n + 1}"), f) })

    // (c, i) IN (('US', 1)), (c, i) <=> ('US', 1) and array(c) = array('US')
    assert(pad(where(In(row(c, i), Seq(row(Literal("US"), Literal(1)))))) ===
      where(In(row(c, i), Seq(row(Literal("US   "), Literal(1))))))
    assert(pad(where(EqualNullSafe(row(c, i), row(Literal("US"), Literal(1))))) ===
      where(EqualNullSafe(row(c, i), row(Literal("US   "), Literal(1)))))
    assert(pad(where(EqualTo(CreateArray(Seq(c)), CreateArray(Seq(Literal("US")))))) ===
      where(EqualTo(CreateArray(Seq(c)), CreateArray(Seq(Literal("US   "))))))
    // A longer constant pads the column, without truncating a longer stored value.
    val padded = pad(where(EqualNullSafe(row(c, i), row(Literal("US    "), Literal(1)))))
    val Seq(paddedRow) = padded.expressions
    assert(paddedRow.collect {
      case CharVarcharUtils.ReadSidePadding(child, 6) if child == c => child
    }.size == 1)
    // A STRING field at the position, and the legacy config, keep the comparison as it is.
    assertUnchanged(where(In(row(v, i), Seq(row(Literal("US"), Literal(1))))))
    assertUnchanged(where(In(row(c, i), Seq(row(v, Literal(1))))))
    withSQLConf(SQLConf.LEGACY_NO_CHAR_PADDING_IN_NESTED_COMPARISON.key -> "true") {
      assertUnchanged(where(In(row(c, i), Seq(row(Literal("US"), Literal(1))))))
    }

    // An IN list that mixes constants with a row value of a STRING field is split, so that the
    // constants are padded on their own, and the constants stay in one IN.
    assert(pad(where(In(row(c, i), Seq(
        row(Literal("US"), Literal(1)), row(v, Literal(2)), row(Literal("DE"), Literal(3)))))) ===
      where(Or(
        In(row(c, i), Seq(row(Literal("US   "), Literal(1)), row(Literal("DE   "), Literal(3)))),
        In(row(c, i), Seq(row(v, Literal(2)))))))
    withSQLConf(SQLConf.LEGACY_NO_CHAR_PADDING_IN_MIXED_IN_LIST.key -> "true") {
      assertUnchanged(where(In(row(c, i), Seq(row(Literal("US"), Literal(1)), row(v, Literal(2))))))
    }

    // A foldable array that is not a literal or a constructor is padded in place.
    val repeat = ArrayRepeat(Literal("US"), Literal(1))
    pad(where(EqualTo(CreateArray(Seq(c)), repeat))).expressions match {
      case Seq(EqualTo(CreateArray(Seq(`c`), _), padded)) =>
        assert(padded.exists(_ == repeat))
        val value = padded.eval().asInstanceOf[ArrayData]
        assert(value.numElements() == 1 && value.getUTF8String(0).toString == "US   ")
      case other => fail(s"Unexpected padding: $other")
    }
  }

  test("an array column padded for a longer constant compares the sizes first") {
    val a = AttributeReference("a", ArrayType(StringType),
      metadata = new MetadataBuilder()
        .putString(CHAR_VARCHAR_TYPE_STRING_METADATA_KEY, "array<char(3)>").build())()
    val literal = CreateArray(Seq(Literal("abcdef")))
    pad(where(EqualTo(a, literal))).expressions match {
      case Seq(If(Not(EqualTo(Size(`a`, false), Literal(1, IntegerType))), Literal(false, _),
          EqualTo(_: ArrayTransform, `literal`))) =>
      case other => fail(s"Unexpected padding: $other")
    }
    // A shorter constant is padded on its own.
    assert(pad(where(EqualTo(a, CreateArray(Seq(Literal("q")))))) ===
      where(EqualTo(a, CreateArray(Seq(Literal("q  "))))))
  }
}
