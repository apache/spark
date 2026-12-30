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

package org.apache.spark.sql.catalyst.optimizer

import java.util.concurrent.atomic.AtomicInteger

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.codegen.CodegenFallback
import org.apache.spark.sql.catalyst.expressions.variant.CanonicalizeVariant
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.types._

class VariantCanonicalizationHelperSuite
  extends VariantCanonicalizationTestBase with ExpressionEvalHelper {
  import InsertVariantCanonicalization._

  private val metadata = new MetadataBuilder().putString("description", "variant field").build()
  private val structType = StructType(Seq(
    StructField("v", VariantType, nullable = false, metadata = metadata),
    StructField("i", IntegerType, nullable = false)))
  private val raw = variant("1.0")
  private val canonical = variant("1")

  test("keep the type, nullability and field metadata of a nullable struct") {
    val input = BoundReference(0, structType, nullable = true)
    val canonicalized = canonicalizeVariantsRecursively(input)
    assert(canonicalized.dataType == structType)
    assert(canonicalized.nullable)
    checkEvaluation(canonicalized, null, InternalRow(null))
    checkEvaluation(canonicalized, InternalRow(canonical, 7), InternalRow(InternalRow(raw, 7)))
  }

  test("evaluate a struct input that is not a plain column only once") {
    val calls = new AtomicInteger()
    val input = CountedVariantStruct(calls, InternalRow(raw, 7), structType)
    val canonicalized = canonicalizeVariantsRecursively(input)
    assert(canonicalized.exists(_.isInstanceOf[With]))
    assert(canonicalized.dataType == structType)
    assert(canonicalized.eval().asInstanceOf[InternalRow].getVariant(0) == canonical)
    assert(calls.get() == 1)

    // The input is only evaluated where the canonicalized value is.
    calls.set(0)
    val guarded = If(Literal(false), canonicalized, Literal.create(null, structType))
    assert(guarded.eval() == null)
    assert(calls.get() == 0)
    checkEvaluation(canonicalized, InternalRow(canonical, 7))
  }

  test("read a NOT NULL struct field of a plain column without a common expression") {
    val inner = StructType(Seq(StructField("v", VariantType)))
    val outer = StructType(Seq(StructField("inner", inner, nullable = false)))
    val input = BoundReference(0, outer, nullable = true)
    val canonicalized = canonicalizeVariantsRecursively(input)

    // The field is read through KnownNotNull, which is as cheap to repeat as the column.
    assert(!canonicalized.exists(_.isInstanceOf[With]))
    assert(canonicalized.dataType == outer)
    checkEvaluation(canonicalized, null, InternalRow(null))
    val row = InternalRow(InternalRow(InternalRow(raw)))
    checkEvaluation(canonicalized, InternalRow(InternalRow(canonical)), row)
  }

  test("canonicalize nested containers once and keep their types") {
    val types = Seq[DataType](structType,
      ArrayType(structType, containsNull = false),
      MapType(StringType, ArrayType(structType), valueContainsNull = false))
    types.foreach { dataType =>
      val input = BoundReference(0, dataType, nullable = true)
      val once = canonicalizeVariantsRecursively(input)
      assert(once.dataType == dataType)
      assert(once.nullable == input.nullable)
      assert(canonicalizeVariantsRecursively(once) eq once)
    }
  }

  test("recognize canonical values through aliases, struct fields and null literals") {
    val v = AttributeReference("v", VariantType)()
    val s = AttributeReference("s", structType)()
    val known = AttributeSet(Seq(v, s))

    assert(isCanonicalized(CanonicalizeVariant(v)))
    assert(isCanonicalized(KnownVariantCanonicalized(s)))
    assert(isCanonicalized(Literal.create(null, VariantType)))
    assert(!isCanonicalized(Literal(raw, VariantType)))
    // An attribute is canonical only if the plan below is known to produce it that way.
    assert(!isCanonicalized(v))
    assert(isCanonicalized(v, known))
    Seq(Alias(v, "alias")(), KnownNotNull(v), GetStructField(s, 0)).foreach { passThrough =>
      assert(isCanonicalized(passThrough, known))
      assert(!isCanonicalized(passThrough))
    }
  }

  test("follow canonical outputs through projections, filters and aggregates") {
    val v = AttributeReference("v", VariantType)()
    val relation = LocalRelation(v)
    val alias = Alias(CanonicalizeVariant(v), "canonical")()
    val output = alias.toAttribute
    val project = Project(Seq(alias, v), relation)
    val filter = Filter(IsNotNull(output), project)
    val aggregate = Aggregate(Seq(output), Seq(output), filter)

    assert(canonicalizedOutputAttributes(relation).isEmpty)
    Seq(project, filter, aggregate).foreach { plan =>
      assert(canonicalizedOutputAttributes(plan) == AttributeSet(Seq(output)))
    }
    val known = canonicalizedOutputAttributes(aggregate)
    assert(canonicalizeVariantsRecursively(output, known) eq output)
  }

  test("treat the output of a union as canonical only if every input is") {
    val v = AttributeReference("v", VariantType)()
    val other = AttributeReference("other", VariantType)()
    val left = Project(Seq(Alias(CanonicalizeVariant(v), "v")()), LocalRelation(v))
    val rawRight = LocalRelation(other)
    val canonicalRight = Project(Seq(Alias(CanonicalizeVariant(other), "other")()), rawRight)
    // Every kind of union outputs the attributes of its first input.
    val unions = Seq[Seq[LogicalPlan] => LogicalPlan](
      Union(_),
      SequentialStreamingUnion(_, byName = false, allowMissingCol = false))
    unions.foreach { union =>
      assert(canonicalizedOutputAttributes(union(Seq(left, rawRight))).isEmpty)
      val both = union(Seq(left, canonicalRight))
      assert(canonicalizedOutputAttributes(both).contains(both.output.head))
    }
  }

  test("treat the output of an Expand as canonical only if every projection is") {
    val v = AttributeReference("v", VariantType)()
    val alias = Alias(CanonicalizeVariant(v), "canonical")()
    val input = Project(Seq(v, alias), LocalRelation(v))
    val canonicalInput = alias.toAttribute
    val output = canonicalInput.newInstance()
    val mixed = Expand(Seq(Seq(canonicalInput), Seq(v)), Seq(output), input)
    assert(canonicalizedOutputAttributes(mixed).isEmpty)
    val canonicalOnly = mixed.copy(projections = Seq(
      Seq(canonicalInput), Seq(Literal.create(null, VariantType))))
    assert(canonicalizedOutputAttributes(canonicalOnly).contains(output))
  }
}

/** A struct-valued expression that counts how often it is evaluated. */
private case class CountedVariantStruct(
    calls: AtomicInteger,
    value: InternalRow,
    override val dataType: StructType) extends LeafExpression with CodegenFallback {
  override def nullable: Boolean = false
  override lazy val deterministic: Boolean = false
  override def eval(input: InternalRow): Any = {
    calls.incrementAndGet()
    value
  }
}
