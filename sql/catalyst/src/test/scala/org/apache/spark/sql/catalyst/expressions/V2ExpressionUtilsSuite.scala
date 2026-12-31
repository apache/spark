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

package org.apache.spark.sql.catalyst.expressions

import java.time.LocalDate

import scala.collection.immutable.BitSet

import org.apache.spark.{SparkFunSuite, SparkIllegalArgumentException}
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.plans.logical.LocalRelation
import org.apache.spark.sql.connector.catalog.{Identifier, InMemoryCatalog}
import org.apache.spark.sql.connector.catalog.functions.{BoundFunction, ScalarFunction, UnboundFunction}
import org.apache.spark.sql.connector.expressions.{Expression => V2Expression, Literal => _, _}
import org.apache.spark.sql.connector.expressions.filter.{Predicate => V2Predicate}
import org.apache.spark.sql.connector.util.V2ExpressionSQLBuilder
import org.apache.spark.sql.types.{BooleanType, CharType, DataType, DateType, Decimal, DecimalType, IntegerType, LongType, StringType, StructType, VarcharType}
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.apache.spark.unsafe.types.UTF8String

class V2ExpressionUtilsSuite extends SparkFunSuite {

  test("SPARK-61495: modeled literals accept external and internal representations") {
    val string = Literal(UTF8String.fromString("Y"), StringType)
    val decimal = Literal(Decimal(new java.math.BigDecimal("1.25")), DecimalType(3, 2))
    val date = Literal(19724, DateType)
    val cases: Seq[(V2Expression, Literal)] = Seq(
      Expressions.literal("Y") -> string,
      Expressions.literal(new java.math.BigDecimal("1.25")) -> decimal,
      Expressions.literal(LocalDate.of(2024, 1, 2)) -> date,
      LiteralValue(string.value, string.dataType) -> string,
      LiteralValue(decimal.value, decimal.dataType) -> decimal,
      LiteralValue(date.value, date.dataType) -> date)
    cases.foreach { case (expression, expected) =>
      assert(V2ExpressionUtils.toCatalyst(expression).contains(expected))
    }
  }

  test("SPARK-61495: invalid modeled literal values cannot be converted") {
    val literals: Seq[V2Expression] = Seq(
      LiteralValue("not an integer", IntegerType),
      LiteralValue(UTF8String.fromString("not an integer"), IntegerType),
      LiteralValue(1, StringType))
    literals.foreach { literal =>
      assert(V2ExpressionUtils.toCatalyst(literal).isEmpty)
    }
  }

  test("SPARK-61495: modeled expressions with invalid arity cannot be converted") {
    val arities = Seq(
      "WIDTH_BUCKET" -> Seq(0, 1, 2, 3, 5),
      "IN" -> Seq(0),
      "BOOLEAN_EXPRESSION" -> Seq(0, 2),
      "CASE_WHEN" -> Seq(0, 1),
      "COALESCE" -> Seq(0),
      "GREATEST" -> Seq(0, 1),
      "LEAST" -> Seq(0, 1))
    arities.foreach { case (name, counts) =>
      counts.foreach { count =>
        val children = Array.fill[V2Expression](count)(LiteralValue(1, IntegerType))
        assert(V2ExpressionUtils.toCatalyst(new GeneralScalarExpression(name, children)).isEmpty,
          s"$name with $count children")
      }
    }
  }

  test("SPARK-61495: valid modeled expressions retain their values after arity checks") {
    val one = LiteralValue(1, IntegerType)
    val two = LiteralValue(2, IntegerType)
    val yes = LiteralValue(true, BooleanType)
    val buckets = LiteralValue(2L, LongType)
    val cases = Seq(
      ("WIDTH_BUCKET", Array[V2Expression](one, LiteralValue(0, IntegerType), two, buckets), 2L),
      ("IN", Array[V2Expression](one), false),
      ("IN", Array[V2Expression](one, one), true),
      ("BOOLEAN_EXPRESSION", Array[V2Expression](yes), true),
      ("CASE_WHEN", Array[V2Expression](yes, one), 1),
      ("CASE_WHEN", Array[V2Expression](yes, one, two), 1),
      ("COALESCE", Array[V2Expression](one), 1),
      ("GREATEST", Array[V2Expression](one, two), 2),
      ("LEAST", Array[V2Expression](one, two), 1))
    cases.foreach { case (name, children, expected) =>
      val converted = V2ExpressionUtils.toCatalyst(new GeneralScalarExpression(name, children))
      assert(converted.get.eval() == expected, name)
    }
  }

  test("SPARK-39313: toCatalystOrdering should fail if V2Expression can not be translated") {
    val supportedV2Sort = SortValue(
      FieldReference("a"), SortDirection.ASCENDING, NullOrdering.NULLS_FIRST)
    val unsupportedV2Sort = supportedV2Sort.copy(
      expression = ApplyTransform("v2Fun", FieldReference("a") :: Nil))
    val exc = intercept[AnalysisException] {
      V2ExpressionUtils.toCatalystOrdering(
        Array(supportedV2Sort, unsupportedV2Sort),
        LocalRelation.apply(AttributeReference("a", StringType)()))
    }
    assert(exc.message.contains("v2Fun(a) ASC NULLS FIRST is not currently supported"))
  }

  test("SPARK-59983: V2 expression with an unknown name should be rendered as a function call") {
    val dateTrunc = new GeneralScalarExpression("DATE_TRUNC",
      Array(LiteralValue(UTF8String.fromString("MONTH"), StringType), FieldReference("a")))
    assert(dateTrunc.toString === "DATE_TRUNC('MONTH', a)")
    assert(dateTrunc.describe() === "DATE_TRUNC('MONTH', a)")
    assert(new GeneralScalarExpression("ABS", Array(dateTrunc)).toString ===
      "ABS(DATE_TRUNC('MONTH', a))")
    val like = new V2Predicate("LIKE",
      Array(FieldReference("a"), LiteralValue(UTF8String.fromString("x%"), StringType)))
    assert(like.toString === "LIKE(a, 'x%')")
    // The SQL builder for pushdown still rejects an unknown name.
    checkError(
      exception = intercept[SparkIllegalArgumentException] {
        new V2ExpressionSQLBuilder().build(dateTrunc)
      },
      condition = "UNEXPECTED_V2_EXPRESSION",
      parameters = Map("expr" -> "DATE_TRUNC('MONTH', a)"))
    checkError(
      exception = intercept[AnalysisException] {
        V2ExpressionUtils.toCatalystOrdering(
          Array(SortValue(dateTrunc, SortDirection.ASCENDING, NullOrdering.NULLS_FIRST)),
          LocalRelation.apply(AttributeReference("a", StringType)()))
      },
      condition = "_LEGACY_ERROR_TEMP_3054",
      parameters = Map("expr" -> "DATE_TRUNC('MONTH', a)"))
  }

  test("SPARK-61341: build LIKE for STARTS_WITH, ENDS_WITH and CONTAINS only with a string " +
      "literal pattern") {
    val builder = new V2ExpressionSQLBuilder()
    def predicate(name: String, pattern: V2Expression): V2Predicate =
      new V2Predicate(name, Array[V2Expression](FieldReference("email"), pattern))

    Seq(StringType, CharType(3), VarcharType(5)).foreach { dataType =>
      val literal = LiteralValue(UTF8String.fromString("ab_"), dataType)
      assert(builder.build(predicate("STARTS_WITH", literal)) ===
        raw"email LIKE 'ab\_%' ESCAPE '\'")
      assert(builder.build(predicate("ENDS_WITH", literal)) === raw"email LIKE '%ab\_' ESCAPE '\'")
      assert(builder.build(predicate("CONTAINS", literal)) === raw"email LIKE '%ab\_%' ESCAPE '\'")
    }

    Seq("STARTS_WITH", "ENDS_WITH", "CONTAINS").foreach { name =>
      Seq(
        FieldReference("email") -> "email",
        // A one-character column name made toString fail with StringIndexOutOfBoundsException.
        FieldReference("a") -> "a",
        LiteralValue(null, StringType) -> "NULL").foreach { case (pattern, patternSQL) =>
        val p = predicate(name, pattern)
        assert(p.toString === s"$name(email, $patternSQL)")
        checkError(
          exception = intercept[SparkIllegalArgumentException] {
            builder.build(p)
          },
          condition = "UNEXPECTED_V2_EXPRESSION",
          parameters = Map("expr" -> s"$name(email, $patternSQL)"))
      }
    }
  }

  test("SPARK-61341: a builder subclass can accept other patterns for STARTS_WITH, ENDS_WITH " +
      "and CONTAINS") {
    // e.g. a builder for a source with a native STARTS_WITH function, which takes a column too
    val builder = new V2ExpressionSQLBuilder() {
      override protected def isSupportedLikePattern(name: String, pattern: V2Expression): Boolean =
        super.isSupportedLikePattern(name, pattern) ||
          (name == "STARTS_WITH" && pattern.isInstanceOf[NamedReference])
      override protected def visitStartsWith(l: String, r: String): String =
        s"STARTS_WITH($l, $r)"
    }
    def predicate(name: String, pattern: V2Expression): V2Predicate =
      new V2Predicate(name, Array[V2Expression](FieldReference("email"), pattern))

    val literal = LiteralValue(UTF8String.fromString("ab"), StringType)
    assert(builder.build(predicate("STARTS_WITH", literal)) === "STARTS_WITH(email, 'ab')")
    assert(builder.build(predicate("ENDS_WITH", literal)) === raw"email LIKE '%ab' ESCAPE '\'")
    assert(builder.build(predicate("CONTAINS", literal)) === raw"email LIKE '%ab%' ESCAPE '\'")

    val column = FieldReference("prefix")
    assert(builder.build(predicate("STARTS_WITH", column)) === "STARTS_WITH(email, prefix)")
    Seq("ENDS_WITH", "CONTAINS").foreach { name =>
      checkError(
        exception = intercept[SparkIllegalArgumentException] {
          builder.build(predicate(name, column))
        },
        condition = "UNEXPECTED_V2_EXPRESSION",
        parameters = Map("expr" -> s"$name(email, prefix)"))
    }
  }

  test("SPARK-50593: a transform argument may be any NamedReference") {
    // A connector can report its own NamedReference rather than Spark's FieldReference. Bucket
    // columns resolve through toCatalystOpt, so it resolves any of them; resolving reads only
    // fieldNames.
    val a = AttributeReference("a", StringType)()
    val custom = new NamedReference {
      override def fieldNames(): Array[String] = Array("a")
    }
    assert(V2ExpressionUtils.toCatalystOpt(custom, LocalRelation(a)).contains(a))
  }

  test("SPARK-59721: resolveRefOpt returns None for an unresolvable reference") {
    val plan = LocalRelation(AttributeReference("a", StringType)())
    assert(V2ExpressionUtils.resolveRefOpt(FieldReference("a"), plan).isDefined)
    assert(V2ExpressionUtils.resolveRefOpt(FieldReference("missing"), plan).isEmpty)
  }

  test("SPARK-59721: resolveRefOpt throws for a missing nested field or an ambiguous reference") {
    val structPlan =
      LocalRelation(AttributeReference("s", new StructType().add("x", IntegerType))())
    checkError(
      exception = intercept[AnalysisException] {
        V2ExpressionUtils.resolveRefOpt(FieldReference("s.missing"), structPlan)
      },
      condition = "FIELD_NOT_FOUND",
      parameters = Map("fieldName" -> "`missing`", "fields" -> "`x`"))

    val ambiguousPlan = LocalRelation(
      AttributeReference("a", StringType)(), AttributeReference("a", StringType)())
    checkError(
      exception = intercept[AnalysisException] {
        V2ExpressionUtils.resolveRefOpt(FieldReference("a"), ambiguousPlan)
      },
      condition = "AMBIGUOUS_REFERENCE",
      parameters = Map("name" -> "`a`", "referenceNames" -> "[`a`, `a`]"))
  }

  test("SPARK-50593: a transform's parameters are the arguments the connector gave as literals") {
    val catalog = new InMemoryCatalog
    catalog.initialize("test", CaseInsensitiveStringMap.empty())
    catalog.createFunction(Identifier.of(Array.empty, "f"), new UnboundFunction {
      override def bind(inputType: StructType): BoundFunction = new ScalarFunction[Int] {
        override def inputTypes(): Array[DataType] = inputType.fields.map(_.dataType)
        override def resultType(): DataType = IntegerType
        override def name(): String = "f"
      }
      override def description(): String = "f"
      override def name(): String = "f"
    })
    val query = LocalRelation(AttributeReference("a", StringType)(),
      AttributeReference("b", IntegerType)())
    def positions(args: V2Expression*): BitSet = V2ExpressionUtils
      .toCatalystTransformOpt(LogicalExpressions.apply("f", args: _*), query, Some(catalog))
      .get.asInstanceOf[TransformExpression].parameterPositions
    val (a, b) = (FieldReference("a"), FieldReference("b"))
    val three = LogicalExpressions.literal(3)

    assert(positions(a) == BitSet.empty)
    assert(positions(three, b) == BitSet(0))
    assert(positions(a, three) == BitSet(1))
    assert(positions(three, three, b) == BitSet(0, 1))
  }

  test("SPARK-50593: only a bucket with an INT count is marked a bucket transform") {
    val catalog = new InMemoryCatalog
    catalog.initialize("test", CaseInsensitiveStringMap.empty())
    catalog.createFunction(Identifier.of(Array.empty, "bucket"), new UnboundFunction {
      override def bind(inputType: StructType): BoundFunction = new ScalarFunction[Int] {
        override def inputTypes(): Array[DataType] = inputType.fields.map(_.dataType)
        override def resultType(): DataType = IntegerType
        override def name(): String = "bucket"
      }
      override def description(): String = "bucket"
      override def name(): String = "bucket"
    })
    val query = LocalRelation(AttributeReference("s", StringType)())
    def marked(count: V2Expression): Boolean = V2ExpressionUtils
      .toCatalystTransformOpt(LogicalExpressions.apply("bucket", count, FieldReference("s")),
        query, Some(catalog))
      .get.asInstanceOf[TransformExpression].fromBucketTransform
    assert(marked(LiteralValue(4, IntegerType)))
    // A count of another type is not the bucket master resolves, so it keeps the column check
    // that `KeyedPartitioning.supportsExpressions` exempts a bucket transform from.
    assert(!marked(LiteralValue(4L, LongType)))
  }

  test("SPARK-50593: a bucket over a nested transform is not taken for a sorted bucket") {
    // Only a `sorted_bucket` with no sort columns is rewritten to `bucket`. Reading a `bucket`
    // through the bucket extractor would cast its nested argument to a column reference.
    val query = LocalRelation(AttributeReference("ts", IntegerType)())
    val nested = LogicalExpressions.apply("bucket", LogicalExpressions.literal(4),
      LogicalExpressions.identity(FieldReference("ts")))
    // No function catalog, so nothing resolves `bucket`; the point is that this does not throw.
    assert(V2ExpressionUtils.toCatalystTransformOpt(nested, query).isEmpty)
  }
}
